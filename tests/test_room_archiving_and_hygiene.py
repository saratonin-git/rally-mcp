"""Tests for room archiving, active room/agent filtering, anti-sprawl hints, and _peers hygiene."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import uuid

import httpx
import pytest
from sqlalchemy import update

from rally_mcp.app import create_app
from rally_mcp.db import get_session
from rally_mcp.models import Agent, RallyRoom, RoomMessage, SubAgent
from rally_mcp.presence import clear_peers_cache, is_test_agent_name
from rally_mcp.rooms import auto_archive_idle_rooms
from test_per_agent_identity_and_webhooks import _seed_oauth_bearer, clean_env  # noqa: F401


async def _call(client: httpx.AsyncClient, token: str, tool: str, args: dict | None = None) -> dict:
    resp = await client.post(
        "/mcp",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        },
        json={
            "jsonrpc": "2.0",
            "id": str(uuid.uuid4()),
            "method": "tools/call",
            "params": {"name": tool, "arguments": args or {}},
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert "error" not in body, body
    sc = body["result"].get("structuredContent")
    if sc is not None:
        return sc
    return json.loads(body["result"]["content"][0]["text"])


@pytest.fixture
async def fresh():
    clear_peers_cache()
    yield
    clear_peers_cache()


def test_is_test_agent_name_classification():
    assert is_test_agent_name("smoke_verify_tmp")
    assert is_test_agent_name("prod-oauth-test")
    assert is_test_agent_name("prd08_bot_a_1234")
    assert is_test_agent_name("sandra-deploy-check")
    assert is_test_agent_name("ss449-check")
    assert is_test_agent_name("test-agent-1")
    assert not is_test_agent_name("claude")
    assert not is_test_agent_name("chatgpt")
    assert not is_test_agent_name("simtheory")
    assert not is_test_agent_name("Patricia")
    assert not is_test_agent_name("cursor")
    assert not is_test_agent_name("asst-a")


@pytest.mark.asyncio
async def test_archive_unarchive_and_list_rooms_filtering(clean_env, fresh):
    tid = f"usr_arch_{uuid.uuid4().hex[:8]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="Cursor")

    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            await _call(client, token, "post_message", {"room_slug": "lobby", "content": "hi lobby"})
            r_active = await _call(client, token, "post_message", {"room_slug": "project-x", "content": "kickoff"})
            assert r_active.get("room_created") is True
            assert "lobby" in r_active.get("existing_active_rooms", [])
            assert "hint" in r_active

            await _call(client, token, "post_message", {"room_slug": "old-room", "content": "ancient note"})

            lob_err = await _call(client, token, "archive_room", {"room_slug": "lobby"})
            assert "error" in lob_err

            arch = await _call(client, token, "archive_room", {"room_slug": "project-x"})
            assert arch["archived"] is True
            assert arch["room"]["archived"] is True
            assert arch["room"]["archived_at"] is not None

            old_ts = datetime.now(timezone.utc) - timedelta(days=20)
            async with get_session() as session:
                await session.execute(
                    update(RallyRoom)
                    .where(RallyRoom.tenant_id == tid, RallyRoom.slug == "old-room")
                    .values(created_at=old_ts)
                )
                await session.execute(
                    update(RoomMessage)
                    .where(RoomMessage.content == "ancient note")
                    .values(created_at=old_ts)
                )

            default_list = await _call(client, token, "list_rooms", {})
            default_slugs = {r["slug"] for r in default_list["rooms"]}
            assert "lobby" in default_slugs
            assert "project-x" not in default_slugs
            assert "old-room" not in default_slugs

            all_list = await _call(client, token, "list_rooms", {"include_archived": True})
            all_slugs = {r["slug"] for r in all_list["rooms"]}
            assert {"lobby", "project-x", "old-room"}.issubset(all_slugs)

            read_arch = await _call(client, token, "read_room", {"room_slug": "project-x"})
            assert read_arch["count"] == 1
            assert read_arch["messages"][0]["content"] == "kickoff"

            unarch = await _call(client, token, "unarchive_room", {"room_slug": "project-x"})
            assert unarch["archived"] is False
            after_list = await _call(client, token, "list_rooms", {})
            assert "project-x" in {r["slug"] for r in after_list["rooms"]}

            very_old_ts = datetime.now(timezone.utc) - timedelta(days=45)
            async with get_session() as session:
                await session.execute(
                    update(RallyRoom)
                    .where(RallyRoom.tenant_id == tid, RallyRoom.slug == "old-room")
                    .values(created_at=very_old_ts)
                )
                await session.execute(
                    update(RoomMessage)
                    .where(RoomMessage.content == "ancient note")
                    .values(created_at=very_old_ts)
                )
            archived_cnt = await auto_archive_idle_rooms()
            assert archived_cnt >= 1

            await _call(client, token, "post_message", {"room_slug": "old-room", "content": "revived!"})
            revived_list = await _call(client, token, "list_rooms", {})
            assert "old-room" in {r["slug"] for r in revived_list["rooms"]}


@pytest.mark.asyncio
async def test_list_agents_hides_stale_and_peers_excludes_test_agents(clean_env, fresh):
    tid = f"usr_hyg_{uuid.uuid4().hex[:8]}"
    tok_live, live_agent = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="Cursor")
    _, stale_agent = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="OldClient")
    _, test_agent = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="prod-oauth-test")

    stale_ts = datetime.now(timezone.utc) - timedelta(days=15)
    now = datetime.now(timezone.utc)
    async with get_session() as session:
        await session.execute(
            update(Agent).where(Agent.id == stale_agent.id).values(last_seen_at=stale_ts)
        )
        await session.execute(
            update(Agent).where(Agent.id == test_agent.id).values(last_seen_at=now)
        )
        session.add(
            SubAgent(
                tenant_id=tid,
                client_agent_id=live_agent.id,
                client_name=live_agent.name,
                agent_id="smoke_verify_tmp",
                agent_name="smoke_verify_tmp",
                threads=[],
                last_seen_at=now,
            )
        )
        session.add(
            SubAgent(
                tenant_id=tid,
                client_agent_id=live_agent.id,
                client_name=live_agent.name,
                agent_id="patricia",
                agent_name="Patricia",
                threads=[],
                last_seen_at=now,
            )
        )

    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            me = await _call(client, tok_live, "whoami", {})
            peer_names = {p["agent_name"] for p in me.get("_peers", [])}
            peer_ids = {p["agent_id"] for p in me.get("_peers", [])}
            assert "Patricia" in peer_names
            assert "smoke_verify_tmp" not in peer_ids
            assert "prod-oauth-test" not in peer_names

            default_agents = await _call(client, tok_live, "list_agents", {})
            agent_names = {a["name"] for a in default_agents["agents"]}
            sub_ids = {s["agent_id"] for s in default_agents["sub_agents"]}
            assert live_agent.name in agent_names
            assert stale_agent.name not in agent_names
            assert test_agent.name not in agent_names
            assert "patricia" in sub_ids
            assert "smoke_verify_tmp" not in sub_ids

            all_agents = await _call(client, tok_live, "list_agents", {"include_stale": True})
            all_names = {a["name"] for a in all_agents["agents"]}
            all_subs = {s["agent_id"] for s in all_agents["sub_agents"]}
            assert {live_agent.name, stale_agent.name, test_agent.name}.issubset(all_names)
            assert {"patricia", "smoke_verify_tmp"}.issubset(all_subs)
