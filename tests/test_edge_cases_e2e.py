"""End-to-end edge-case tests for Rally: room pause/resume, CORS/auth parity,
cross-tenant LISTEN/NOTIFY isolation, malformed tool inputs, and debug mirror resilience."""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest
from sqlalchemy import text

from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent
from rally_mcp.rooms import start_room_listener, stop_room_listener

from conftest import call_tool, call_tool_bearer

async def seed_agent_single(tenant_id: str, name: str, display_name: str) -> str:
    """Seed a single test agent and return its token."""
    from rally_mcp.auth import generate_token, hash_token
    from rally_mcp.db import get_session
    from rally_mcp.models import Agent
    token = generate_token()
    async with get_session() as session:
        session.add(
            Agent(
                tenant_id=tenant_id,
                name=name,
                display_name=display_name,
                platform="simtheory",
                capabilities=["coding"],
                description=f"{display_name} ({tenant_id})",
                token_hash=hash_token(token),
            )
        )
    return token







@pytest.mark.asyncio
async def test_room_pause_and_resume_resets_turn_counter() -> None:
    """Room hits turn cap -> pauses -> blocks agent posts -> resume unpauses & resets counter."""
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"edge-resume-{suffix}"
    room_slug = f"pause-room-{suffix}"

    try:
        tok = await seed_agent_single(tenant, "bot", "Pause Bot")
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {
                        "action": "join",
                        "room_slug": room_slug,
                        "session_id": "chat-a",
                        "max_turns_without_human": 2,
                    },
                )

                # Turn 1 and Turn 2 succeed; Turn 2 hits the cap and pauses the room.
                p1 = await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {"action": "post", "room_slug": room_slug, "session_id": "chat-a", "content": "turn 1"},
                )
                assert p1["paused_for_human"] is False

                p2 = await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {"action": "post", "room_slug": room_slug, "session_id": "chat-b", "content": "turn 2"},
                )
                assert p2["paused_for_human"] is True

                # Turn 3 while paused raises RoomPausedForHumanError cleanly (no 500).
                p3 = await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {"action": "post", "room_slug": room_slug, "session_id": "chat-a", "content": "turn 3"},
                    expect_error=True,
                )
                assert "RoomPausedForHumanError" in p3["error"]

                # Resume unpauses the room and resets consecutive_agent_turns to 0.
                resumed = await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {"action": "resume", "room_slug": room_slug},
                )
                assert resumed["resumed"] is True
                assert resumed["room"]["paused_for_human"] is False
                assert resumed["room"]["consecutive_agent_turns"] == 0

                # Agent can post again cleanly after resume.
                p4 = await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {"action": "post", "room_slug": room_slug, "session_id": "chat-a", "content": "after resume"},
                )
                assert p4["paused_for_human"] is False
                assert p4["message"]["content"] == "after resume"
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_auth_cors_preflight_and_path_auth_parity() -> None:
    """Verify OPTIONS /mcp CORS preflight, 401 on missing/bad token, /health public, and path-auth parity."""
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"edge-auth-{suffix}"

    try:
        tok = await seed_agent_single(tenant, "bot", "Auth Bot")
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. Public /health
                health = await client.get("/health")
                assert health.status_code == 200
                assert health.json()["status"] == "ok"

                # 2. CORS preflight OPTIONS /mcp succeeds without auth
                opt = await client.options(
                    "/mcp",
                    headers={
                        "Origin": "https://simtheory.ai",
                        "Access-Control-Request-Method": "POST",
                        "Access-Control-Request-Headers": "Authorization, Content-Type",
                    },
                )
                assert opt.status_code in (200, 204), opt.text
                assert "access-control-allow-origin" in {k.lower() for k in opt.headers.keys()}

                # 3. Missing token -> 401
                no_auth = await client.post("/mcp", json={"jsonrpc": "2.0", "id": "1", "method": "tools/list"})
                assert no_auth.status_code == 401

                # 4. Invalid Bearer token -> 401
                bad_auth = await client.post(
                    "/mcp",
                    headers={"Authorization": "Bearer amcp_not_a_real_token"},
                    json={"jsonrpc": "2.0", "id": "2", "method": "tools/list"},
                )
                assert bad_auth.status_code == 401

                # 5. Invalid path token -> 401
                bad_path = await client.post(
                    "/mcp/amcp_not_a_real_token",
                    json={"jsonrpc": "2.0", "id": "3", "method": "tools/list"},
                )
                assert bad_path.status_code == 401

                # 6. Path-auth (/mcp/<token>) has exact parity with Bearer header auth
                who_header = await call_tool_bearer(client, tok, "agents", {"action": "whoami"}, use_path_auth=False)
                who_path = await call_tool_bearer(client, tok, "agents", {"action": "whoami"}, use_path_auth=True)
                assert who_header == who_path
                assert who_path["tenant_id"] == tenant
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_cross_tenant_pg_notify_wakeup_isolation() -> None:
    """External pg_notify for tenant B must NOT wake a waiter in tenant A on the same room slug."""
    await init_db()
    await start_room_listener()
    suffix = uuid.uuid4().hex[:8]
    tenant_a = f"pg-iso-a-{suffix}"
    tenant_b = f"pg-iso-b-{suffix}"
    shared_room = f"pg-room-{suffix}"

    try:
        tok_a = await seed_agent_single(tenant_a, "bot", "Bot A")
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool_bearer(
                    client,
                    tok_a,
                    "rooms",
                    {"action": "join", "room_slug": shared_room, "session_id": "chat-1"},
                )

                wait_task = asyncio.create_task(
                    call_tool_bearer(
                        client,
                        tok_a,
                        "rooms",
                        {
                            "action": "wait",
                            "room_slug": shared_room,
                            "session_id": "chat-1",
                            "timeout_seconds": 1,
                        },
                    )
                )
                await asyncio.sleep(0.15)

                # Emit pg_notify for tenant B on the exact same room slug.
                async with get_session() as session:
                    await session.execute(
                        text("SELECT pg_notify('rally_room_messages', :payload)"),
                        {"payload": f"{tenant_b}:{shared_room}"},
                    )

                res = await wait_task
                assert res["timed_out"] is True
                assert res["count"] == 0
    finally:
        await stop_room_listener()
        await close_db()


@pytest.mark.asyncio
async def test_malformed_tool_inputs_return_structured_errors() -> None:
    """Missing required fields or bad UUIDs return clean structured errors instead of 500s."""
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"edge-err-{suffix}"

    try:
        tok = await seed_agent_single(tenant, "bot", "Error Bot")
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Missing content on rooms(action="post")
                r_post = await call_tool_bearer(
                    client, tok, "rooms", {"action": "post", "room_slug": f"err-{suffix}"}
                )
                assert "error" in r_post

                # Non-existent room on rooms(action="read") returns empty gracefully (no 500)
                r_read = await call_tool_bearer(
                    client, tok, "rooms", {"action": "read", "room_slug": f"does-not-exist-{suffix}"}
                )
                assert r_read["room"] is None
                assert r_read["count"] == 0

                # Missing artifact_id / invalid UUID on artifacts(action="get")
                a_missing = await call_tool_bearer(client, tok, "artifacts", {"action": "get"})
                assert "error" in a_missing

                a_bad_uuid = await call_tool_bearer(
                    client, tok, "artifacts", {"action": "get", "artifact_id": "not-a-uuid"}
                )
                assert "error" in a_bad_uuid

                # Missing required fields on triggers(action="request_action") and respond
                t_req = await call_tool_bearer(client, tok, "triggers", {"action": "request_action"})
                assert "error" in t_req

                t_resp = await call_tool_bearer(
                    client, tok, "triggers", {"action": "respond", "action_id": "not-a-uuid", "status": "completed"}
                )
                assert "error" in t_resp
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_debug_mirror_failure_is_non_blocking() -> None:
    """If RALLY_DEBUG_MIRROR_WEBHOOK_URL points to an unreachable endpoint, room posts still succeed cleanly."""
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"edge-mirror-{suffix}"
    room_slug = f"mirror-room-{suffix}"
    prev_url = settings.rally_debug_mirror_webhook_url

    try:
        # Point debug mirror to an unreachable localhost port.
        settings.rally_debug_mirror_webhook_url = "http://127.0.0.1:1/dead-mirror"
        tok = await seed_agent_single(tenant, "bot", "Mirror Bot")
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {"action": "join", "room_slug": room_slug, "session_id": "chat-a"},
                )
                post_res = await call_tool_bearer(
                    client,
                    tok,
                    "rooms",
                    {
                        "action": "post",
                        "room_slug": room_slug,
                        "session_id": "chat-a",
                        "content": "Post should succeed even if mirror is dead",
                    },
                )
                assert post_res["message"]["content"] == "Post should succeed even if mirror is dead"
                # Allow background mirror task to settle cleanly without unhandled exceptions.
                await asyncio.sleep(0.1)
    finally:
        settings.rally_debug_mirror_webhook_url = prev_url
        await close_db()
