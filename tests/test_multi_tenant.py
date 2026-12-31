"""Multi-tenant isolation tests for Rally (`tenant_id` scoping across rooms, discovery, triggers, artifacts)."""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest

from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent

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

from rally_mcp.rooms import start_room_listener, stop_room_listener






@pytest.mark.asyncio
async def test_multi_tenant_isolation_rooms_discovery_artifacts_and_triggers() -> None:
    await init_db()
    await start_room_listener()
    suffix = uuid.uuid4().hex[:8]
    tenant_a = f"tenant-a-{suffix}"
    tenant_b = f"tenant-b-{suffix}"
    shared_room = f"shared-room-{suffix}"

    try:
        # Both tenants can use the exact same agent name ("bot") without colliding.
        tok_a = await seed_agent_single(tenant_a, "bot", "Tenant A Bot")
        tok_b = await seed_agent_single(tenant_b, "bot", "Tenant B Bot")

        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. whoami reports tenant_id
                who_a = await call_tool_bearer(client, tok_a, "agents", {"action": "whoami"})
                who_b = await call_tool_bearer(client, tok_b, "agents", {"action": "whoami"})
                assert who_a["tenant_id"] == tenant_a
                assert who_b["tenant_id"] == tenant_b

                # 2. agents(action="list") only sees own tenant
                list_a = await call_tool_bearer(client, tok_a, "agents", {"action": "list"})
                assert [a["display_name"] for a in list_a["agents"]] == ["Tenant A Bot"]

                # 3. register_session + find_chats are strictly tenant-isolated
                await call_tool_bearer(
                    client,
                    tok_a,
                    "agents",
                    {
                        "action": "register_session",
                        "current_topic": f"secret-topic-a-{suffix}",
                        "tags": ["alpha"],
                    },
                )
                await call_tool_bearer(
                    client,
                    tok_b,
                    "agents",
                    {
                        "action": "register_session",
                        "current_topic": f"secret-topic-b-{suffix}",
                        "tags": ["alpha"],
                    },
                )
                find_a = await call_tool_bearer(
                    client, tok_a, "agents", {"action": "find", "tags": ["alpha"]}
                )
                assert len(find_a["sessions"]) == 1
                assert find_a["sessions"][0]["current_topic"] == f"secret-topic-a-{suffix}"

                # 4. Rooms with the exact same slug are completely isolated (including wait_for_reply)
                await call_tool_bearer(
                    client,
                    tok_a,
                    "rooms",
                    {"action": "join", "room_slug": shared_room, "session_id": "chat-1"},
                )
                await call_tool_bearer(
                    client,
                    tok_b,
                    "rooms",
                    {"action": "join", "room_slug": shared_room, "session_id": "chat-1"},
                )

                # Tenant A waits on shared_room; Tenant B posts to shared_room -> Tenant A must NOT wake up.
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
                await call_tool_bearer(
                    client,
                    tok_b,
                    "rooms",
                    {
                        "action": "post",
                        "room_slug": shared_room,
                        "session_id": "chat-2",
                        "content": "Tenant B private message",
                    },
                )
                wait_res = await wait_task
                assert wait_res["timed_out"] is True
                assert wait_res["count"] == 0

                # Tenant A read sees zero messages from Tenant B
                read_a = await call_tool_bearer(
                    client,
                    tok_a,
                    "rooms",
                    {
                        "action": "read",
                        "room_slug": shared_room,
                        "session_id": "chat-1",
                        "unread_only": False,
                    },
                )
                assert read_a["messages"] == []

                # 5. Artifacts cannot be read across tenants
                art_a = await call_tool_bearer(
                    client,
                    tok_a,
                    "artifacts",
                    {"action": "upload", "name": "secret.txt", "content": "tenant-a-only"},
                )
                art_id = art_a["artifact"]["id"]
                art_b_get = await call_tool_bearer(
                    client,
                    tok_b,
                    "artifacts",
                    {"action": "get", "artifact_id": art_id},
                )
                assert "error" in art_b_get

                # 6. Action requests cannot be listed or responded to across tenants
                act_a = await call_tool_bearer(
                    client,
                    tok_a,
                    "triggers",
                    {
                        "action": "request_action",
                        "to_agent": "bot",
                        "action_type": "read",
                        "resource": "repo/secret",
                        "instruction": "Inspect tenant A only",
                    },
                )
                action_id = act_a["id"]
                pending_b = await call_tool_bearer(client, tok_b, "triggers", {"action": "pending"})
                assert all(item["id"] != action_id for item in pending_b["actions"])

                resp_b = await call_tool_bearer(
                    client,
                    tok_b,
                    "triggers",
                    {"action": "respond", "action_id": action_id, "status": "completed"},
                )
                assert "error" in resp_b
    finally:
        await stop_room_listener()
        await close_db()
