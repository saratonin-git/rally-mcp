"""Tests for per-agent identity, per-room turn pause config, metadata-only push webhooks, and cross-tenant isolation."""

from __future__ import annotations

import hashlib
import hmac
import json
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest
from sqlalchemy import select

from conftest import call_tool_bearer, rpc
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.mailer import MemoryMailer, set_mailer
from rally_mcp.models import Agent, OAuthClient, OAuthClientAgent, OAuthTokenRecord, OAuthUser, TenantWebhook
from rally_mcp import webhooks as wh_mod


async def _seed_oauth_bearer(
    *,
    email: str,
    tenant_id: str,
    client_name: str,
) -> tuple[str, Agent]:
    """Create an OAuthUser + OAuthClient + Agent + Bearer OAuthToken directly in DB for fast tests."""
    await init_db()
    raw_token = f"rat_{uuid.uuid4().hex}{uuid.uuid4().hex}"
    client_id = f"cli_{uuid.uuid4().hex[:16]}"
    now = datetime.now(timezone.utc)

    async with get_session() as session:
        user = (
            await session.execute(select(OAuthUser).where(OAuthUser.tenant_id == tenant_id))
        ).scalar_one_or_none()
        if user is None:
            user = OAuthUser(email=email, tenant_id=tenant_id)
            session.add(user)
            await session.flush()

        client = OAuthClient(
            client_id=client_id,
            client_name=client_name,
            redirect_uris=["https://example.com/cb"],
            grant_types=["authorization_code"],
            response_types=["code"],
        )
        session.add(client)

        agent = Agent(
            tenant_id=tenant_id,
            name=client_name.lower(),
            display_name=client_name,
            platform="oauth",
            token_hash=hash_token(generate_token()),
            last_seen_at=now,
        )
        session.add(agent)
        await session.flush()

        session.add(OAuthClientAgent(user_id=user.id, client_id=client_id, agent_id=agent.id))
        session.add(
            OAuthTokenRecord(
                token_hash=hash_token(raw_token),
                token_type="access",
                user_id=user.id,
                client_id=client_id,
                agent_id=agent.id,
                scopes=["rally"],
                expires_at=datetime(2099, 1, 1, tzinfo=timezone.utc),
            )
        )
        await session.flush()
    return raw_token, agent


@pytest.fixture
async def clean_env(monkeypatch):
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    set_mailer(MemoryMailer())
    wh_mod.set_http_transport(None)
    monkeypatch.setattr(wh_mod, "RETRY_BACKOFF_SECONDS", (0.01, 0.01, 0.01))
    await init_db()
    yield
    await wh_mod.drain_webhooks(timeout=5.0)
    await wh_mod.close_webhook_client()
    wh_mod.set_http_transport(None)
    await close_db()


async def test_every_oauth_tool_exposes_identity_params_and_host_guidance(clean_env):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await rpc(client, "/mcp", "tools/list", headers={"Authorization": f"Bearer {token}"})
            tools = res["tools"]
            assert len(tools) >= 18
            for tool in tools:
                props = tool["inputSchema"]["properties"]
                required = set(tool["inputSchema"].get("required", []))
                for field in ("agent_id", "agent_name", "thread_id"):
                    assert field in props, f"{tool['name']} missing {field}"
                    assert field not in required, f"{tool['name']}.{field} must be optional"
                    desc = props[field].get("description", "").lower()
                    assert "host platform" in desc and "not invent" in desc, (
                        f"{tool['name']}.{field} description missing host-platform guidance"
                    )


async def test_identity_validation_rejects_bad_charset_and_lengths(clean_env):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            for bad_args in (
                {"agent_id": "bad/slash"},
                {"agent_id": "has space"},
                {"agent_id": "a" * 129},
                {"agent_name": "n" * 81},
                {"thread_id": "bad thread!"},
                {"thread_id": "t" * 129},
            ):
                r = await client.post(
                    "/mcp",
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": "whoami", "arguments": bad_args},
                    },
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                        "Accept": "application/json, text/event-stream",
                    },
                )
                body = r.json()
                assert body["result"]["isError"] is True, f"Expected error for {bad_args}, got {body}"

            # Valid edge values succeed
            ok = await call_tool_bearer(
                client,
                token,
                "whoami",
                {
                    "agent_id": "asst_01.ab:cd-ef",
                    "agent_name": "Patricia",
                    "thread_id": "chat_99.xy:z-1",
                },
            )
            assert ok["client"] == "simtheory"
            assert ok["agent_id"] == "asst_01.ab:cd-ef"
            assert ok["agent_name"] == "Patricia"
            assert ok["thread_id"] == "chat_99.xy:z-1"
            assert ok["identity"]["tenant_id"] == tid


async def test_per_agent_unread_cursors_and_self_skip_by_agent_id(clean_env):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            # Agent A posts with sender_label="label-1"
            m1 = await call_tool_bearer(
                client,
                token,
                "post_message",
                {
                    "room_slug": "multi",
                    "content": "hello from A",
                    "sender_label": "label-1",
                    "agent_id": "agent-a",
                    "agent_name": "Patricia",
                    "thread_id": "thread-a1",
                },
            )
            assert m1["sender_agent_id"] == "agent-a"

            # Agent A reads unread_only with a DIFFERENT sender_label — must STILL skip own message by agent_id!
            read_a = await call_tool_bearer(
                client,
                token,
                "read_room",
                {
                    "room_slug": "multi",
                    "unread_only": True,
                    "sender_label": "totally-different-label",
                    "agent_id": "agent-a",
                    "agent_name": "Patricia",
                    "thread_id": "thread-a1",
                },
            )
            assert read_a["count"] == 0

            # Agent B (thread-b1) sees A's message once, then cursor advances so second read is empty
            read_b1 = await call_tool_bearer(
                client,
                token,
                "read_room",
                {
                    "room_slug": "multi",
                    "unread_only": True,
                    "agent_id": "agent-b",
                    "agent_name": "Coder",
                    "thread_id": "thread-b1",
                },
            )
            assert read_b1["count"] == 1
            assert read_b1["messages"][0]["content"] == "hello from A"

            read_b1_again = await call_tool_bearer(
                client,
                token,
                "read_room",
                {
                    "room_slug": "multi",
                    "unread_only": True,
                    "agent_id": "agent-b",
                    "agent_name": "Coder",
                    "thread_id": "thread-b1",
                },
            )
            assert read_b1_again["count"] == 0

            # Agent B on a DIFFERENT thread (thread-b2) has its own independent read cursor!
            read_b2 = await call_tool_bearer(
                client,
                token,
                "read_room",
                {
                    "room_slug": "multi",
                    "unread_only": True,
                    "agent_id": "agent-b",
                    "agent_name": "Coder",
                    "thread_id": "thread-b2",
                },
            )
            assert read_b2["count"] == 1

            # Agent B posts a reply; Agent A calls wait_for_reply (without since) and gets B's reply immediately
            await call_tool_bearer(
                client,
                token,
                "post_message",
                {
                    "room_slug": "multi",
                    "content": "reply from B",
                    "agent_id": "agent-b",
                    "agent_name": "Coder",
                    "thread_id": "thread-b1",
                },
            )
            wait_a = await call_tool_bearer(
                client,
                token,
                "wait_for_reply",
                {
                    "room_slug": "multi",
                    "timeout_seconds": 1,
                    "agent_id": "agent-a",
                    "agent_name": "Patricia",
                    "thread_id": "thread-a1",
                },
            )
            assert wait_a["timed_out"] is False
            assert wait_a["count"] == 1
            assert wait_a["messages"][0]["content"] == "reply from B"

            # list_agents includes both sub-agents with {agent_id, agent_name, client, last_seen, threads}
            agents_res = await call_tool_bearer(
                client,
                token,
                "list_agents",
                {"agent_id": "agent-a"},
            )
            subs = {s["agent_id"]: s for s in agents_res["sub_agents"]}
            assert "agent-a" in subs and "agent-b" in subs
            assert subs["agent-a"]["agent_name"] == "Patricia"
            assert subs["agent-a"]["client"] == "simtheory"
            assert subs["agent-a"]["is_self"] is True
            assert "thread-a1" in subs["agent-a"]["threads"]
            assert subs["agent-b"]["agent_name"] == "Coder"
            assert set(subs["agent-b"]["threads"]) == {"thread-b1", "thread-b2"}
            assert subs["agent-b"]["last_seen"] is not None


async def test_request_action_targets_agent_id_and_client_slash_name_and_filters_pending(clean_env):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            # Register two sub-agents by posting
            await call_tool_bearer(
                client, token, "post_message",
                {"room_slug": "r", "content": "hi", "agent_id": "uuid-patricia", "agent_name": "Patricia", "thread_id": "th-p"},
            )
            await call_tool_bearer(
                client, token, "post_message",
                {"room_slug": "r", "content": "yo", "agent_id": "uuid-coder", "agent_name": "Coder", "thread_id": "th-c"},
            )

            # Request 1 targeted by agent_id
            req1 = await call_tool_bearer(
                client, token, "request_action",
                {
                    "to_agent": "uuid-coder",
                    "action_type": "read",
                    "resource": "repo/app.py",
                    "instruction": "Review app.py",
                    "agent_id": "uuid-patricia",
                    "agent_name": "Patricia",
                    "thread_id": "th-p",
                },
            )
            assert req1["to_agent"] == "simtheory"
            assert req1["to_agent_id"] == "uuid-coder"
            assert req1["from_agent_id"] == "uuid-patricia"

            # Request 2 targeted by client/agent_name
            req2 = await call_tool_bearer(
                client, token, "request_action",
                {
                    "to_agent": "simtheory/Patricia",
                    "action_type": "write",
                    "resource": "notes.md",
                    "instruction": "Summarize findings",
                    "agent_id": "uuid-coder",
                    "agent_name": "Coder",
                    "thread_id": "th-c",
                },
            )
            assert req2["to_agent_id"] == "uuid-patricia"

            # list_pending_requests filters by calling agent_id
            pending_coder = await call_tool_bearer(
                client, token, "list_pending_requests", {"agent_id": "uuid-coder"}
            )
            assert [r["id"] for r in pending_coder["requests"]] == [req1["id"]]

            pending_pat = await call_tool_bearer(
                client, token, "list_pending_requests", {"agent_id": "uuid-patricia"}
            )
            assert [r["id"] for r in pending_pat["requests"]] == [req2["id"]]

            # Patricia CANNOT respond to Coder's request
            bad_resp = await client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {
                        "name": "respond_to_request",
                        "arguments": {
                            "action_id": req1["id"],
                            "status": "completed",
                            "agent_id": "uuid-patricia",
                        },
                    },
                },
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert bad_resp.json()["result"]["isError"] is True

            # Coder CAN respond to Coder's request
            ok_resp = await call_tool_bearer(
                client, token, "respond_to_request",
                {
                    "action_id": req1["id"],
                    "status": "completed",
                    "result": {"summary": "Looks good"},
                    "agent_id": "uuid-coder",
                },
            )
            assert ok_resp["status"] == "completed"


async def test_configurable_room_turn_pause_including_off(clean_env):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            # Configure room with max_turns_without_human = 2
            cfg = await call_tool_bearer(
                client, token, "configure_room",
                {"room_slug": "short-pause", "max_turns_without_human": 2},
            )
            assert cfg["configured"] is True
            assert cfg["room"]["max_turns_without_human"] == 2

            await call_tool_bearer(client, token, "post_message", {"room_slug": "short-pause", "content": "turn 1"})
            p2 = await call_tool_bearer(client, token, "post_message", {"room_slug": "short-pause", "content": "turn 2"})
            assert p2["paused_for_human"] is True

            # Turn 3 fails while paused
            r3 = await client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "post_message", "arguments": {"room_slug": "short-pause", "content": "turn 3"}},
                },
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                },
            )
            assert r3.json()["result"]["isError"] is True

            # Disable pause (0 = off) -> unpauses room and allows >10 consecutive turns
            cfg_off = await call_tool_bearer(
                client, token, "configure_room",
                {"room_slug": "short-pause", "max_turns_without_human": 0},
            )
            assert cfg_off["room"]["max_turns_without_human"] == 0
            assert cfg_off["room"]["paused_for_human"] is False

            for i in range(12):
                res = await call_tool_bearer(
                    client, token, "post_message",
                    {"room_slug": "short-pause", "content": f"unlimited {i}"},
                )
                assert res["paused_for_human"] is False


async def test_tenant_webhook_contract_headers_payload_ssrf_retries_and_autodisable(clean_env, monkeypatch):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")

    deliveries: list[dict[str, Any]] = []
    attempt_counter = {"n": 0}
    mode = {"behavior": "ok"}

    def handler(request: httpx.Request) -> httpx.Response:
        attempt_counter["n"] += 1
        raw = request.content.decode("utf-8")
        deliveries.append({
            "url": str(request.url),
            "headers": dict(request.headers),
            "raw": raw,
            "json": json.loads(raw),
        })
        if mode["behavior"] == "flaky" and attempt_counter["n"] < 3:
            return httpx.Response(503, text="try again")
        if mode["behavior"] == "always_fail":
            return httpx.Response(500, text="boom")
        return httpx.Response(200, json={"ok": True})

    wh_mod.set_http_transport(httpx.MockTransport(handler))

    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            # SSRF / HTTPS validation checks
            for bad_url in (
                "http://hooks.example.com/rally",
                "https://127.0.0.1/rally",
                "https://localhost/rally",
                "https://10.0.0.5/rally",
                "https://169.254.169.254/latest/meta-data",
                "https://[::1]/rally",
            ):
                err = await call_tool_bearer(client, token, "set_webhook", {"url": bad_url})
                assert "error" in err, f"Expected SSRF/HTTPS rejection for {bad_url}"

            # Register valid HTTPS webhook
            reg = await call_tool_bearer(
                client, token, "set_webhook",
                {"url": "https://hooks.example.com/rally", "events": ["message.created", "action.requested"]},
            )
            assert reg["webhook_id"]
            secret = reg["secret"]
            assert secret and secret.startswith("whsec_")

            # get_webhook never exposes secret
            got = await call_tool_bearer(client, token, "get_webhook", {})
            assert got["configured"] is True
            assert "secret" not in got["webhook"]

            # Agent A posts secret content -> webhook delivers metadata ONLY, to=None
            secret_msg = "SUPER_SECRET_MESSAGE_BODY_XYZ"
            m1 = await call_tool_bearer(
                client, token, "post_message",
                {
                    "room_slug": "hook-room",
                    "content": secret_msg,
                    "agent_id": "agent-a",
                    "agent_name": "Patricia",
                    "thread_id": "th-a",
                },
            )
            await wh_mod.drain_webhooks(timeout=5.0)
            assert len(deliveries) == 1
            d1 = deliveries[0]
            # Verify exact headers & HMAC signature
            ts = d1["headers"]["x-rally-timestamp"]
            sig = d1["headers"]["x-rally-signature"]
            eid = d1["headers"]["x-rally-event-id"]
            expected_sig = "v1=" + hmac.new(
                secret.encode("utf-8"),
                f"{ts}.{d1['raw']}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            assert sig == expected_sig
            assert eid == d1["json"]["event_id"]

            # Verify exact metadata-only payload (NO message content!)
            assert secret_msg not in d1["raw"]
            p1 = d1["json"]
            assert set(p1.keys()) == {
                "event", "event_id", "tenant_id", "created_at",
                "room_slug", "message_id", "action_id", "from", "to",
            }
            assert p1["event"] == "message.created"
            assert p1["tenant_id"] == tid
            assert p1["room_slug"] == "hook-room"
            assert p1["message_id"] == m1["id"]
            assert p1["action_id"] is None
            assert p1["from"] == {"client": "simtheory", "agent_id": "agent-a", "agent_name": "Patricia"}
            assert p1["to"] is None

            # Agent B replies -> "to" resolves to Agent A's agent_id + thread_id!
            deliveries.clear()
            m2 = await call_tool_bearer(
                client, token, "post_message",
                {
                    "room_slug": "hook-room",
                    "content": "reply from B",
                    "agent_id": "agent-b",
                    "agent_name": "Coder",
                    "thread_id": "th-b",
                },
            )
            await wh_mod.drain_webhooks(timeout=5.0)
            assert len(deliveries) == 1
            p2 = deliveries[0]["json"]
            assert p2["message_id"] == m2["id"]
            assert p2["from"] == {"client": "simtheory", "agent_id": "agent-b", "agent_name": "Coder"}
            assert p2["to"] == {"agent_id": "agent-a", "thread_id": "th-a"}

            # action.requested -> metadata-only (NO instruction!), "to" = resolved target
            deliveries.clear()
            secret_instruction = "TOP_SECRET_INSTRUCTION_999"
            act = await call_tool_bearer(
                client, token, "request_action",
                {
                    "to_agent": "agent-b",
                    "action_type": "read",
                    "resource": "secrets.txt",
                    "instruction": secret_instruction,
                    "agent_id": "agent-a",
                    "agent_name": "Patricia",
                    "thread_id": "th-a",
                },
            )
            await wh_mod.drain_webhooks(timeout=5.0)
            assert len(deliveries) == 1
            assert secret_instruction not in deliveries[0]["raw"]
            pa = deliveries[0]["json"]
            assert pa["event"] == "action.requested"
            assert pa["room_slug"] is None
            assert pa["message_id"] is None
            assert pa["action_id"] == act["id"]
            assert pa["from"] == {"client": "simtheory", "agent_id": "agent-a", "agent_name": "Patricia"}
            assert pa["to"] == {"agent_id": "agent-b", "thread_id": "th-b"}

            # Self action (agent-a -> agent-a) must NOT deliver webhook!
            deliveries.clear()
            await call_tool_bearer(
                client, token, "request_action",
                {
                    "to_agent": "agent-a",
                    "action_type": "read",
                    "resource": "self.txt",
                    "instruction": "noop",
                    "agent_id": "agent-a",
                    "agent_name": "Patricia",
                },
            )
            await wh_mod.drain_webhooks(timeout=5.0)
            assert len(deliveries) == 0

            # Rotate secret -> new secret signs subsequent deliveries
            rot = await call_tool_bearer(client, token, "rotate_webhook_secret", {})
            new_secret = rot["secret"]
            assert new_secret != secret
            deliveries.clear()
            attempt_counter["n"] = 0
            mode["behavior"] = "flaky"
            await call_tool_bearer(
                client, token, "post_message",
                {"room_slug": "hook-room", "content": "retry test", "agent_id": "agent-a", "agent_name": "Patricia"},
            )
            await wh_mod.drain_webhooks(timeout=5.0)
            assert attempt_counter["n"] == 3  # failed twice with 503, succeeded on 3rd attempt
            last_d = deliveries[-1]
            expected_new = "v1=" + hmac.new(
                new_secret.encode("utf-8"),
                f"{last_d['headers']['x-rally-timestamp']}.{last_d['raw']}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            assert last_d["headers"]["x-rally-signature"] == expected_new

            # Auto-disable after 20 consecutive failures
            mode["behavior"] = "always_fail"
            wh_uuid = uuid.UUID(reg["webhook_id"])
            for _ in range(20):
                await wh_mod._record_tenant_webhook_result(
                    webhook_id=wh_uuid,
                    event_id=str(uuid.uuid4()),
                    status_code=500,
                    error="HTTP 500",
                    succeeded=False,
                )
            got_disabled = await call_tool_bearer(client, token, "get_webhook", {})
            assert got_disabled["webhook"]["enabled"] is False
            assert got_disabled["webhook"]["failure_count"] == 20

            # delete_webhook removes it
            deleted = await call_tool_bearer(client, token, "delete_webhook", {})
            assert deleted["deleted"] is True
            got_after = await call_tool_bearer(client, token, "get_webhook", {})
            assert got_after["configured"] is False


async def test_cross_tenant_isolation_with_identical_ids_rooms_keys_and_webhooks(clean_env):
    tid_a = f"usr_{uuid.uuid4().hex[:16]}"
    tid_b = f"usr_{uuid.uuid4().hex[:16]}"
    tok_a, _ = await _seed_oauth_bearer(email=f"{tid_a}@example.com", tenant_id=tid_a, client_name="simtheory")
    tok_b, _ = await _seed_oauth_bearer(email=f"{tid_b}@example.com", tenant_id=tid_b, client_name="simtheory")

    deliveries_by_url: dict[str, list[dict[str, Any]]] = {"a": [], "b": []}

    def handler(request: httpx.Request) -> httpx.Response:
        bucket = "a" if "/tenant-a" in str(request.url) else "b"
        deliveries_by_url[bucket].append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"ok": True})

    wh_mod.set_http_transport(httpx.MockTransport(handler))

    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            # Configure webhooks for both tenants
            await call_tool_bearer(client, tok_a, "set_webhook", {"url": "https://hooks.example.com/tenant-a"})
            await call_tool_bearer(client, tok_b, "set_webhook", {"url": "https://hooks.example.com/tenant-b"})

            # Both tenants use IDENTICAL agent_id, agent_name, thread_id, room_slug, and idempotency_key
            shared_identity = {
                "agent_id": "assistant-shared-1",
                "agent_name": "Patricia",
                "thread_id": "thread-shared-1",
            }
            await call_tool_bearer(
                client, tok_a, "post_message",
                {"room_slug": "shared-room", "content": "TENANT_A_ONLY_MSG", **shared_identity},
            )
            await call_tool_bearer(
                client, tok_b, "post_message",
                {"room_slug": "shared-room", "content": "TENANT_B_ONLY_MSG", **shared_identity},
            )
            await wh_mod.drain_webhooks(timeout=5.0)

            # Webhooks strictly isolated by tenant
            assert len(deliveries_by_url["a"]) == 1
            assert deliveries_by_url["a"][0]["tenant_id"] == tid_a
            assert len(deliveries_by_url["b"]) == 1
            assert deliveries_by_url["b"][0]["tenant_id"] == tid_b

            # Rooms & messages strictly isolated
            read_a = await call_tool_bearer(client, tok_a, "read_room", {"room_slug": "shared-room", **shared_identity})
            read_b = await call_tool_bearer(client, tok_b, "read_room", {"room_slug": "shared-room", **shared_identity})
            assert [m["content"] for m in read_a["messages"]] == ["TENANT_A_ONLY_MSG"]
            assert [m["content"] for m in read_b["messages"]] == ["TENANT_B_ONLY_MSG"]

            # Sub-agents strictly isolated
            await call_tool_bearer(
                client, tok_a, "post_message",
                {"room_slug": "shared-room", "content": "from a2", "agent_id": "only-in-a", "agent_name": "OnlyA"},
            )
            agents_b = await call_tool_bearer(client, tok_b, "list_agents", {})
            assert all(s["agent_id"] != "only-in-a" for s in agents_b["sub_agents"])

            # Action requests + identical idempotency_key strictly isolated
            req_a = await call_tool_bearer(
                client, tok_a, "request_action",
                {
                    "to_agent": "assistant-shared-1",
                    "action_type": "read",
                    "resource": "a-file",
                    "instruction": "tenant A task",
                    "idempotency_key": "shared-idem-key",
                    "agent_id": "only-in-a",
                },
            )
            req_b = await call_tool_bearer(
                client, tok_b, "request_action",
                {
                    "to_agent": "assistant-shared-1",
                    "action_type": "read",
                    "resource": "b-file",
                    "instruction": "tenant B task",
                    "idempotency_key": "shared-idem-key",
                    **shared_identity,
                },
            )
            assert req_a["id"] != req_b["id"]

            pend_a = await call_tool_bearer(client, tok_a, "list_pending_requests", {"agent_id": "assistant-shared-1"})
            pend_b = await call_tool_bearer(client, tok_b, "list_pending_requests", {"agent_id": "assistant-shared-1"})
            assert [r["id"] for r in pend_a["requests"]] == [req_a["id"]]
            assert [r["id"] for r in pend_b["requests"]] == [req_b["id"]]

            # Tenant B cannot respond to Tenant A's action request
            cross_resp = await call_tool_bearer(
                client, tok_b, "respond_to_request",
                {"action_id": req_a["id"], "status": "completed", "agent_id": "assistant-shared-1"},
            )
            assert "error" in cross_resp

            # Artifacts strictly isolated
            art_a = await call_tool_bearer(
                client, tok_a, "upload_artifact",
                {"name": "secret-a.txt", "content": "SECRET_A", **shared_identity},
            )
            art_b_fetch = await call_tool_bearer(
                client, tok_b, "get_artifact",
                {"artifact_id": art_a["artifact"]["id"], **shared_identity},
            )
            assert "error" in art_b_fetch

            # get_webhook strictly isolated
            wh_a = await call_tool_bearer(client, tok_a, "get_webhook", {})
            wh_b = await call_tool_bearer(client, tok_b, "get_webhook", {})
            assert wh_a["webhook"]["url"].endswith("/tenant-a")
            assert wh_b["webhook"]["url"].endswith("/tenant-b")
async def test_webhook_dns_ssrf_blocked_on_register_and_delivery(clean_env, monkeypatch):
    tid = f"usr_{uuid.uuid4().hex[:16]}"
    token, _ = await _seed_oauth_bearer(email=f"{tid}@example.com", tenant_id=tid, client_name="simtheory")

    async def fake_resolve_private(host: str, port: int) -> list[str]:
        return ["10.0.0.42"]

    monkeypatch.setattr(wh_mod, "_resolve_host", fake_resolve_private)
    wh_mod.set_http_transport(None)

    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            res = await call_tool_bearer(
                client, token, "set_webhook", {"url": "https://rebind.example.com/hook"}
            )
            assert "error" in res
            assert "non-public" in res["error"].lower()

    # Also verify _send_tenant_webhook_once blocks private DNS resolution at delivery time
    ok, status, err = await wh_mod._send_tenant_webhook_once(
        url="https://rebind.example.com/hook",
        secret="whsec_test",
        event_id=str(uuid.uuid4()),
        raw_body="{}",
    )
    assert ok is False
    assert status is None
    assert err and err.startswith("Blocked:")
