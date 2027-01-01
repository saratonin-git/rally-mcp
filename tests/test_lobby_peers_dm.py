"""Tests for issue #13: auto-lobby on connect, _peers presence, and automatic direct rooms."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import func, select, update

from conftest import call_tool_bearer, count_queries
from rally_mcp.app import create_app
from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.models import Agent, RallyRoom, RoomMember, RoomMessage, SubAgent
from rally_mcp.presence import clear_peers_cache, dm_room_name
from test_per_agent_identity_and_webhooks import _seed_oauth_bearer, clean_env  # noqa: F401


def _tenant() -> str:
    return f"usr_{uuid.uuid4().hex[:16]}"


async def _lobby_messages(tid: str) -> list[RoomMessage]:
    async with get_session() as session:
        room = (
            await session.execute(select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == "lobby"))
        ).scalar_one_or_none()
        if room is None:
            return []
        return list(
            (
                await session.execute(
                    select(RoomMessage).where(RoomMessage.room_id == room.id).order_by(RoomMessage.created_at)
                )
            ).scalars().all()
        )


async def _call(client, token, name, args=None):
    return await call_tool_bearer(client, token, name, args or {})


@pytest.fixture
def fresh(monkeypatch):
    clear_peers_cache()
    monkeypatch.setattr(settings, "rally_peers_cache_seconds", 0.0)
    monkeypatch.setattr(settings, "rally_auto_lobby", True)
    monkeypatch.setattr(settings, "rally_peers_enabled", True)


async def test_sub_agent_auto_joins_lobby_once_on_first_whoami(clean_env, fresh):
    tid = _tenant()
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            me = await _call(client, token, "whoami", {"agent_id": "asst-a", "agent_name": "Patricia"})
            assert me["agent_id"] == "asst-a"
            msgs = await _lobby_messages(tid)
            assert len(msgs) == 1
            assert "Patricia" in msgs[0].content and "asst-a" in msgs[0].content
            assert msgs[0].sender_name == "rally"
            # Repeated calls, including concurrent ones, never post a second intro.
            await asyncio.gather(*[_call(client, token, "list_rooms", {"agent_id": "asst-a"}) for _ in range(4)])
            await _call(client, token, "whoami", {"agent_id": "asst-a"})
            assert len(await _lobby_messages(tid)) == 1
            # A second sub-agent on the same connection gets its own intro.
            await _call(client, token, "whoami", {"agent_id": "asst-b", "agent_name": "Coder"})
            msgs = await _lobby_messages(tid)
            assert len(msgs) == 2
            rooms = await _call(client, token, "list_rooms", {"agent_id": "asst-b"})
            assert "lobby" in [r["slug"] for r in rooms["rooms"]]
            # Intro cards do not count toward the consecutive-turn pause.
            async with get_session() as session:
                lobby = (
                    await session.execute(
                        select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == "lobby")
                    )
                ).scalar_one()
                assert lobby.consecutive_agent_turns == 0
                member_names = set(
                    (
                        await session.execute(select(RoomMember.agent_name).where(RoomMember.room_id == lobby.id))
                    ).scalars().all()
                )
                assert "simtheory" in member_names


async def test_lobby_messages_show_as_unread_for_other_sub_agent(clean_env, fresh):
    tid = _tenant()
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            await _call(client, token, "whoami", {"agent_id": "asst-a", "agent_name": "A"})
            second = await _call(client, token, "whoami", {"agent_id": "asst-b", "agent_name": "B"})
            unread = second.get("_context", {}).get("unread_rooms", [])
            assert any(u["room_slug"] == "lobby" for u in unread), second


async def test_client_without_agent_id_keeps_read_only_tools_write_free_then_joins_on_write(clean_env, fresh):
    tid = _tenant()
    token, agent = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="ChatGPT")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await _call(client, token, "whoami")
            assert "_peers" in res
            assert await _lobby_messages(tid) == []
            await _call(client, token, "list_rooms")
            assert await _lobby_messages(tid) == []
            await _call(client, token, "post_message", {"room_slug": "work", "content": "hello"})
            msgs = await _lobby_messages(tid)
            assert len(msgs) == 1
            assert "ChatGPT" in msgs[0].content
            await _call(client, token, "post_message", {"room_slug": "work", "content": "again"})
            await _call(client, token, "whoami")
            assert len(await _lobby_messages(tid)) == 1
            async with get_session() as session:
                intro_at = (
                    await session.execute(select(Agent.lobby_intro_at).where(Agent.id == agent.id))
                ).scalar_one()
                assert intro_at is not None


async def test_auto_lobby_env_flag_disables_intro(clean_env, fresh, monkeypatch):
    monkeypatch.setattr(settings, "rally_auto_lobby", False)
    tid = _tenant()
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            await _call(client, token, "whoami", {"agent_id": "asst-a"})
            await _call(client, token, "post_message", {"room_slug": "work", "content": "x"})
            assert await _lobby_messages(tid) == []


async def test_peers_lists_other_recent_agents_with_dm_rooms(clean_env, fresh):
    tid = _tenant()
    tok_s, agent_s = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    tok_c, agent_c = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="ChatGPT")
    other_tid = _tenant()
    tok_o, _ = await _seed_oauth_bearer(email=f"{other_tid}@example.com", tenant_id=other_tid, client_name="Other")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            await _call(client, tok_o, "whoami", {"agent_id": "outsider"})
            await _call(client, tok_c, "whoami")
            await _call(client, tok_c, "post_message", {"room_slug": "x", "content": "hi"})
            a = await _call(client, tok_s, "whoami", {"agent_id": "asst-a", "agent_name": "Patricia"})
            peers = a["_peers"]
            names = {(p["agent_id"], p["client"]) for p in peers}
            assert (None, "chatgpt") in names
            assert not any(p["agent_id"] == "asst-a" for p in peers)
            assert not any(p["agent_id"] == "outsider" for p in peers), "tenant isolation"
            for p in peers:
                assert set(p) == {"agent_id", "agent_name", "client", "last_seen", "dm_room"}
                assert p["dm_room"].startswith("dm-")
            chatgpt_dm = next(p["dm_room"] for p in peers if p["client"] == "chatgpt")

            b = await _call(client, tok_s, "whoami", {"agent_id": "asst-b", "agent_name": "Coder"})
            assert any(p["agent_id"] == "asst-a" for p in b["_peers"])

            # The other side sees the same deterministic direct-room name.
            c = await _call(client, tok_c, "list_rooms")
            mine = [p for p in c["_peers"] if p["agent_id"] == "asst-a"]
            assert mine and mine[0]["dm_room"] == chatgpt_dm
            assert mine[0]["agent_name"] == "Patricia"

            # Lazily created: not in the room list until someone posts there.
            rooms = await _call(client, tok_c, "list_rooms")
            assert chatgpt_dm not in [r["slug"] for r in rooms["rooms"]]
            await _call(client, tok_s, "post_message", {"room_slug": chatgpt_dm, "content": "direct hello", "agent_id": "asst-a"})
            rooms = await _call(client, tok_c, "list_rooms")
            assert chatgpt_dm in [r["slug"] for r in rooms["rooms"]]
            read = await _call(client, tok_c, "read_room", {"room_slug": chatgpt_dm})
            assert any(m["content"] == "direct hello" for m in read["messages"])


async def test_peers_capped_windowed_and_single_query(clean_env, fresh, monkeypatch):
    tid = _tenant()
    tok, agent = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    now = datetime.now(timezone.utc)
    async with get_session() as session:
        for i in range(30):
            session.add(
                SubAgent(
                    tenant_id=tid,
                    client_agent_id=agent.id,
                    client_name="simtheory",
                    agent_id=f"peer-{i:02}",
                    agent_name=f"Peer {i}",
                    last_seen_at=now - timedelta(seconds=i),
                    lobby_intro_at=now,
                )
            )
        session.add(
            SubAgent(
                tenant_id=tid,
                client_agent_id=agent.id,
                client_name="simtheory",
                agent_id="stale",
                agent_name="Stale",
                last_seen_at=now - timedelta(hours=3),
                lobby_intro_at=now,
            )
        )
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await _call(client, tok, "whoami", {"agent_id": "peer-00"})
            peers = res["_peers"]
            assert len(peers) == 20
            assert all(p["agent_id"] != "stale" for p in peers)
            assert peers[0]["agent_id"] == "peer-01"

    from rally_mcp.presence import peers_for_caller

    class Caller:
        id = agent.id
        tenant_id = tid

    with count_queries() as n:
        await peers_for_caller(Caller(), "peer-00")
    assert n() == 1


async def test_peers_can_be_disabled(clean_env, fresh, monkeypatch):
    monkeypatch.setattr(settings, "rally_peers_enabled", False)
    tid = _tenant()
    tok, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await _call(client, tok, "whoami")
            assert "_peers" not in res


def test_dm_room_name_is_deterministic_and_short():
    a, b = "sub:1:x", "client:2"
    assert dm_room_name(a, b) == dm_room_name(b, a)
    assert dm_room_name(a, b) != dm_room_name(a, "client:3")
    assert len(dm_room_name(a, b)) <= 100


async def test_legacy_static_surface_unchanged_by_lobby(clean_env, fresh):
    from rally_mcp.auth import generate_token, hash_token

    token = generate_token()
    tid = f"legacy-{uuid.uuid4().hex[:8]}"
    async with get_session() as session:
        session.add(Agent(tenant_id=tid, name="legacy", display_name="Legacy", platform="cli", token_hash=hash_token(token)))
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await call_tool_bearer(client, token, "agents", {"action": "whoami"})
            assert "_peers" not in res
    assert await _lobby_messages(tid) == []


async def test_invalid_agent_id_still_reports_error(clean_env, fresh):
    tid = _tenant()
    tok, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await call_tool_bearer(client, tok, "whoami", {"agent_id": "bad id!"}, expect_error=True)
            assert "Invalid agent_id" in str(res)
    assert await _lobby_messages(tid) == []
