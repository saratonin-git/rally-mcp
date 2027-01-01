"""Security audit tests: adversarial cross-tenant isolation, IDOR, size limits, headers, and log redaction."""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any

import httpx
import pytest

from conftest import call_tool_bearer
from rally_mcp import webhooks
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.cli import _RedactMcpPathTokenFilter
from rally_mcp.config import settings
from rally_mcp.db import get_session, init_db
from rally_mcp.discovery import find_chats_service, register_session_service
from rally_mcp.models import Agent, AgentWebhook
from rally_mcp.rooms import start_room_listener, stop_room_listener
from test_oauth import _complete_oauth_login, _register_client, _reset_db_pool, oauth_env  # noqa: F401


async def _seed_agent(tenant_id: str, name: str, display_name: str) -> tuple[Agent, str]:
    token = generate_token()
    async with get_session() as session:
        agent = Agent(
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            platform="mcp",
            capabilities=["coding"],
            description=f"{display_name} ({tenant_id})",
            token_hash=hash_token(token),
        )
        session.add(agent)
        await session.flush()
        return agent, token


def test_access_log_redacts_mcp_url_path_tokens() -> None:
    filt = _RedactMcpPathTokenFilter()
    secret_tok = "amcp_SUPER_SECRET_TOKEN_VALUE_1234567890"
    record = logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg='%s - "%s %s HTTP/%s" %d',
        args=("10.42.0.1:12345", "POST", f"/mcp/{secret_tok}", "1.1", 200),
        exc_info=None,
    )
    assert filt.filter(record) is True
    formatted = record.getMessage()
    assert secret_tok not in formatted
    assert "/mcp/[REDACTED]" in formatted


@pytest.mark.asyncio
async def test_api_docs_disabled_by_default_and_security_headers_present() -> None:
    await init_db()
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.headers.get("x-content-type-options") == "nosniff"
            assert health.headers.get("referrer-policy") == "strict-origin-when-cross-origin"
            assert health.headers.get("x-frame-options") == "DENY"

            # Swagger / ReDoc / OpenAPI are disabled by default (fall through to MCP 401)
            assert (await client.get("/docs")).status_code == 401
            assert (await client.get("/redoc")).status_code == 401
            assert (await client.get("/openapi.json")).status_code == 401


@pytest.mark.asyncio
async def test_adversarial_cross_tenant_isolation_and_idor_static_agents() -> None:
    """Two static tenants with colliding agent names, room slugs, session_ids, and idempotency keys."""
    await init_db()
    await start_room_listener()
    suffix = uuid.uuid4().hex[:8]
    tenant_a = f"audit-a-{suffix}"
    tenant_b = f"audit-b-{suffix}"
    room_slug = f"handoff-{suffix}"
    idem_key = f"idem-shared-{suffix}"

    received_webhooks: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        received_webhooks.append({"url": str(request.url), "body": request.content.decode("utf-8")})
        return httpx.Response(200, json={"ok": True})

    webhooks.set_http_transport(httpx.MockTransport(handler))
    try:
        # Both tenants have identically named agents ("alpha" and "beta")
        _, tok_a1 = await _seed_agent(tenant_a, "alpha", "A-Alpha")
        agent_a2, tok_a2 = await _seed_agent(tenant_a, "beta", "A-Beta")
        _, tok_b1 = await _seed_agent(tenant_b, "alpha", "B-Alpha")
        _, tok_b2 = await _seed_agent(tenant_b, "beta", "B-Beta")

        async with get_session() as session:
            session.add(
                AgentWebhook(
                    agent_id=agent_a2.id,
                    url="https://hooks-a.example.com/rally",
                    events=["action.requested", "room.message"],
                    secret=webhooks.generate_webhook_secret(),
                    enabled=True,
                )
            )

        app = create_app()
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:

                # 1. Artifact IDOR: Tenant A uploads secret artifact; Tenant B tries to fetch by exact UUID
                art_a = await call_tool_bearer(
                    client,
                    tok_a1,
                    "artifacts",
                    {"action": "upload", "name": "secrets.txt", "content": "TENANT_A_CONFIDENTIAL"},
                )
                art_id_a = art_a["artifact"]["id"]

                idor_art = await call_tool_bearer(
                    client, tok_b1, "artifacts", {"action": "get", "artifact_id": art_id_a}
                )
                random_art = await call_tool_bearer(
                    client, tok_b1, "artifacts", {"action": "get", "artifact_id": str(uuid.uuid4())}
                )
                assert "error" in idor_art and "not found" in idor_art["error"].lower()
                assert "TENANT_A_CONFIDENTIAL" not in str(idor_art)
                # Same error shape as a nonexistent UUID (no existence oracle)
                assert "not found" in random_art["error"].lower()

                # 2. ActionRequest IDOR & colliding idempotency_key
                act_a = await call_tool_bearer(
                    client,
                    tok_a1,
                    "triggers",
                    {
                        "action": "request_action",
                        "to_agent": "beta",
                        "action_type": "read",
                        "resource": "repo-a",
                        "instruction": "SECRET_INSTRUCTION_A",
                        "idempotency_key": idem_key,
                    },
                )
                action_id_a = act_a["id"]
                await webhooks.drain_webhooks()
                received_webhooks.clear()

                # Tenant B uses the EXACT SAME from_agent ("alpha"), to_agent ("beta"), and idempotency_key
                act_b = await call_tool_bearer(
                    client,
                    tok_b1,
                    "triggers",
                    {
                        "action": "request_action",
                        "to_agent": "beta",
                        "action_type": "read",
                        "resource": "repo-b",
                        "instruction": "SECRET_INSTRUCTION_B",
                        "idempotency_key": idem_key,
                    },
                )
                assert act_b["id"] != action_id_a
                assert act_b["instruction"] == "SECRET_INSTRUCTION_B"
                await webhooks.drain_webhooks()
                # Tenant A's webhook must NOT have fired for Tenant B's action request
                assert received_webhooks == []

                # Tenant B's beta tries IDOR respond on Tenant A's action_id
                idor_resp = await call_tool_bearer(
                    client,
                    tok_b2,
                    "triggers",
                    {"action": "respond", "action_id": action_id_a, "status": "completed", "result": {"pwned": True}},
                )
                assert "error" in idor_resp and "not found" in idor_resp["error"].lower()

                # Tenant A's action must still be pending and untouched
                pending_a = await call_tool_bearer(client, tok_a2, "triggers", {"action": "pending"})
                assert any(a["id"] == action_id_a and a["status"] == "pending" for a in pending_a["actions"])

                # 3. Room slug collision: Tenant A posts and pauses room; Tenant B cannot read or resume it
                await call_tool_bearer(
                    client,
                    tok_a1,
                    "rooms",
                    {"action": "join", "room_slug": room_slug, "session_id": "chat-1", "max_turns_without_human": 1},
                )
                await call_tool_bearer(
                    client,
                    tok_a1,
                    "rooms",
                    {"action": "post", "room_slug": room_slug, "session_id": "chat-1", "content": "TENANT_A_ROOM_SECRET"},
                )

                # Tenant B reads and tries to resume the same slug
                read_b = await call_tool_bearer(
                    client, tok_b1, "rooms", {"action": "read", "room_slug": room_slug, "session_id": "chat-1", "unread_only": False}
                )
                assert read_b["count"] == 0
                assert "TENANT_A_ROOM_SECRET" not in str(read_b)

                resume_b = await call_tool_bearer(client, tok_b1, "rooms", {"action": "resume", "room_slug": room_slug})
                assert "error" in resume_b  # Tenant B has no room with this slug yet

                # Tenant A's room is still paused
                paused_err = await call_tool_bearer(
                    client,
                    tok_a2,
                    "rooms",
                    {"action": "post", "room_slug": room_slug, "session_id": "chat-2", "content": "should fail"},
                    expect_error=True,
                )
                assert "RoomPausedForHumanError" in str(paused_err)
    finally:
        webhooks.set_http_transport(None)
        await stop_room_listener()


@pytest.mark.asyncio
async def test_adversarial_oauth_cross_tenant_isolation(oauth_env) -> None:  # noqa: F811
    """Two self-serve OAuth users with colliding room slugs, sender_labels, artifacts, and action IDs."""
    app = create_app()
    suffix = uuid.uuid4().hex[:8]
    room_slug = f"oauth-room-{suffix}"

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            c1 = await _register_client(client, client_name="Simtheory")
            c2 = await _register_client(client, client_name="Simtheory")

            tok_alice = (await _complete_oauth_login(client, oauth_env, client_id=c1["client_id"], email=f"alice-{suffix}@example.com"))["access_token"]
            tok_bob = (await _complete_oauth_login(client, oauth_env, client_id=c2["client_id"], email=f"bob-{suffix}@example.com"))["access_token"]

            who_alice = await call_tool_bearer(client, tok_alice, "whoami", {})
            who_bob = await call_tool_bearer(client, tok_bob, "whoami", {})
            assert who_alice["tenant_id"] != who_bob["tenant_id"]
            assert who_alice["tenant_id"].startswith("usr_")
            assert who_bob["tenant_id"].startswith("usr_")

            # Alice posts to room_slug and uploads artifact
            await call_tool_bearer(
                client,
                tok_alice,
                "post_message",
                {"room_slug": room_slug, "content": "ALICE_PRIVATE_MSG", "sender_label": "chat-1"},
            )
            art = await call_tool_bearer(
                client,
                tok_alice,
                "upload_artifact",
                {"name": "alice.txt", "content": "ALICE_PRIVATE_ARTIFACT"},
            )
            alice_art_id = art["artifact"]["id"]

            # Bob cannot see Alice's room, messages, agents, or artifact
            bob_rooms = await call_tool_bearer(client, tok_bob, "list_rooms", {})
            assert not any(r["slug"] == room_slug for r in bob_rooms["rooms"])

            bob_read = await call_tool_bearer(client, tok_bob, "read_room", {"room_slug": room_slug, "sender_label": "chat-1"})
            assert bob_read["count"] == 0
            assert "ALICE_PRIVATE_MSG" not in str(bob_read)

            bob_art = await call_tool_bearer(client, tok_bob, "get_artifact", {"artifact_id": alice_art_id})
            assert "error" in bob_art and "not found" in bob_art["error"].lower()
            assert "ALICE_PRIVATE_ARTIFACT" not in str(bob_art)


@pytest.mark.asyncio
async def test_input_size_limits_and_like_escaping(monkeypatch: pytest.MonkeyPatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"limits-{suffix}"
    agent, tok = await _seed_agent(tenant, "tester", "Tester")

    monkeypatch.setattr(settings, "rally_max_message_chars", 100)
    monkeypatch.setattr(settings, "rally_max_artifact_chars", 200)
    monkeypatch.setattr(settings, "rally_max_room_slug_chars", 32)
    monkeypatch.setattr(settings, "rally_max_artifact_ids_per_message", 3)

    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            # Oversized room_slug rejected cleanly
            bad_slug = await call_tool_bearer(
                client, tok, "rooms", {"action": "post", "room_slug": "a" * 33, "content": "hi"}
            )
            assert "error" in bad_slug and "maximum length" in bad_slug["error"]

            # Oversized message content rejected cleanly
            bad_msg = await call_tool_bearer(
                client, tok, "rooms", {"action": "post", "room_slug": f"r-{suffix}", "content": "x" * 101}
            )
            assert "error" in bad_msg and "maximum length" in bad_msg["error"]

            # Too many artifact_ids rejected cleanly
            bad_ids = await call_tool_bearer(
                client,
                tok,
                "rooms",
                {"action": "post", "room_slug": f"r-{suffix}", "content": "hi", "artifact_ids": ["1", "2", "3", "4"]},
            )
            assert "error" in bad_ids and "artifact_ids" in bad_ids["error"]

            # Oversized artifact rejected cleanly
            bad_art = await call_tool_bearer(
                client, tok, "artifacts", {"action": "upload", "name": "big.txt", "content": "y" * 201}
            )
            assert "error" in bad_art and "maximum length" in bad_art["error"]

            # Extreme retention_days clamped instead of overflowing timedelta
            join_res = await call_tool_bearer(
                client,
                tok,
                "rooms",
                {"action": "join", "room_slug": f"clamp-{suffix}", "retention_days": 99_999_999, "max_turns_without_human": 99_999},
            )
            assert join_res["room"]["retention_days"] == 90
            assert join_res["room"]["max_turns_without_human"] == 1000

    # Discovery LIKE wildcard escaping
    await register_session_service(agent, current_topic="ordinary-topic", environment="dev")
    wildcard_res = await find_chats_service(tenant_id=tenant, query="%%%")
    assert wildcard_res["count"] == 0
