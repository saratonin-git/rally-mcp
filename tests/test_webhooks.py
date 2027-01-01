"""End-to-end tests for outbound webhook subscriptions, HMAC signing, retries, and echo-loop prevention."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import uuid
from typing import Any

import httpx
import pytest
from sqlalchemy import delete

from rally_mcp import webhooks
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.mcp_server import set_legacy_tools_enabled
from rally_mcp.models import Agent, AgentWebhook, Artifact, Handoff, Message, Workspace

from conftest import MCP_HEADERS, call_tool





def _verify_stripe_signature(secret: str, raw_body: bytes, sig_header: str) -> None:
    parts = dict(item.split("=", 1) for item in sig_header.split(","))
    assert "t" in parts and "v1" in parts, f"Malformed X-Hub-Signature: {sig_header}"
    expected = hmac.new(
        secret.encode("utf-8"),
        f"{parts['t']}.{raw_body.decode('utf-8')}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    assert hmac.compare_digest(parts["v1"], expected), "HMAC signature mismatch!"


@pytest.mark.asyncio
async def test_drain_completed_task_before_discard_callback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(webhooks, "_pending_tasks", set())

    async def deliver() -> None:
        return None

    task = webhooks._track_task(deliver())
    await asyncio.sleep(0)  # Delivery finished; its done callback can still be queued.
    assert task.done()
    await webhooks.drain_webhooks(timeout=0.25)
    assert not webhooks._pending_tasks


@pytest.mark.asyncio
async def test_drain_includes_newly_scheduled_deliveries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(webhooks, "_pending_tasks", set())
    delivered = asyncio.Event()

    async def child() -> None:
        await asyncio.sleep(0.01)
        delivered.set()

    async def parent() -> None:
        webhooks._track_task(child())

    webhooks._track_task(parent())
    await webhooks.drain_webhooks(timeout=1)
    assert delivered.is_set()
    assert not webhooks._pending_tasks


@pytest.mark.asyncio
async def test_drain_still_times_out_on_unfinished_work(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(webhooks, "_pending_tasks", set())
    task = webhooks._track_task(asyncio.Event().wait())
    try:
        with pytest.raises(TimeoutError):
            await webhooks.drain_webhooks(timeout=0.05)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_webhooks_full_lifecycle(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify registration, secret non-disclosure, HMAC signing, all events, no echo loops, retries, and deletion."""
    await init_db()

    suffix = uuid.uuid4().hex[:8]
    alice_name = f"wh-alice-{suffix}"
    bob_name = f"wh-bob-{suffix}"
    ws_slug = f"wh-ws-{suffix}"

    alice_token = generate_token()
    bob_token = generate_token()

    async with get_session() as session:
        session.add_all(
            [
                Agent(
                    name=alice_name,
                    display_name="Alice",
                    platform="grok",
                    capabilities=["research"],
                    token_hash=hash_token(alice_token),
                ),
                Agent(
                    name=bob_name,
                    display_name="Bob",
                    platform="simtheory",
                    capabilities=["coding"],
                    token_hash=hash_token(bob_token),
                ),
            ]
        )

    received: list[dict[str, Any]] = []
    flaky_failures_remaining = {"count": 0}

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        raw_body = request.content
        payload = json.loads(raw_body.decode("utf-8"))
        received.append(
            {
                "url": str(request.url),
                "headers": dict(request.headers),
                "raw_body": raw_body,
                "payload": payload,
            }
        )
        if flaky_failures_remaining["count"] > 0:
            flaky_failures_remaining["count"] -= 1
            return httpx.Response(502, text="Bad Gateway")
        return httpx.Response(200, json={"ok": True})

    monkeypatch.setattr(webhooks, "RETRY_BACKOFF_SECONDS", (0.01, 0.02, 0.03))
    webhooks.set_http_transport(httpx.MockTransport(_mock_handler))

    set_legacy_tools_enabled(True)
    try:
        test_app = create_app()
        async with test_app.router.lifespan_context(test_app):
            transport = httpx.ASGITransport(app=test_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                alice_url = f"/mcp/{alice_token}"
                bob_url = "/mcp"
                bob_headers = {"Authorization": f"Bearer {bob_token}"}

                # 1. Validation: reject http:// URL and invalid event names
                bad_url = await call_tool(
                    client, alice_url, "webhooks", {"action": "register", "url": "http://insecure.example.com/hook"}
                )
                assert "error" in bad_url

                bad_ev = await call_tool(
                    client,
                    alice_url,
                    "webhooks", {"action": "register", "url": "https://alice.example.com/hook", "events": ["not.a.real.event"]},
                )
                assert "error" in bad_ev

                # 2. Register webhooks for both agents (auto-secret for Alice, custom secret + Bearer header for Bob)
                reg_alice = await call_tool(
                    client,
                    alice_url,
                    "webhooks", {"action": "register", "url": "https://alice.example.com/hook"},
                )
                assert reg_alice["created"] is True
                assert reg_alice["secret_shown_once"] is True
                alice_secret = reg_alice["secret"]
                assert alice_secret.startswith("whsec_")

                bob_secret = "whsec_bob_custom_secret"
                reg_bob = await call_tool(
                    client,
                    bob_url,
                    "webhooks", {"action": "register", 
                        "url": "https://bob.example.com/hook",
                        "secret": bob_secret,
                        "auth_header_name": "Authorization",
                        "auth_header_value": "Bearer bob-static-token",
                    },
                    headers=bob_headers,
                )
                assert reg_bob["created"] is True
                assert reg_bob["webhook"]["has_custom_auth"] is True

                # 3. get_webhook never returns plaintext secret or auth_header_value
                got_alice = await call_tool(client, alice_url, "webhooks", {"action": "get"})
                assert got_alice["configured"] is True
                assert "secret" not in got_alice
                assert "secret" not in got_alice["webhook"]
                assert got_alice["webhook"]["has_secret"] is True

                got_bob = await call_tool(
                    client, bob_url, "webhooks", {"action": "get"}, headers=bob_headers
                )
                assert "auth_header_value" not in got_bob["webhook"]
                assert got_bob["webhook"]["auth_header_name"] == "Authorization"

                # 4. test_webhook delivers signed `webhook.test` and reports HTTP 200
                test_res = await call_tool(client, alice_url, "webhooks", {"action": "test"})
                assert test_res["delivered"] is True
                assert test_res["status_code"] == 200
                assert test_res["event"] == "webhook.test"
                assert len(received) == 1
                _verify_stripe_signature(
                    alice_secret, received[0]["raw_body"], received[0]["headers"]["x-hub-signature"]
                )
                assert received[0]["headers"]["x-hub-event-id"] == test_res["event_id"]

                # 5. DM from Alice -> Bob fires `dm.received` ONLY to Bob (no echo loop to Alice)
                received.clear()
                await call_tool(
                    client,
                    alice_url,
                    "workspaces", {"action": "post_message", "target": bob_name, "content": "Hey Bob, wake up!"},
                )
                await webhooks.drain_webhooks()
                assert len(received) == 1
                dm_req = received[0]
                assert dm_req["url"] == "https://bob.example.com/hook"
                assert dm_req["headers"]["authorization"] == "Bearer bob-static-token"
                _verify_stripe_signature(
                    bob_secret, dm_req["raw_body"], dm_req["headers"]["x-hub-signature"]
                )
                dm_payload = dm_req["payload"]
                assert dm_payload["event"] == "dm.received"
                assert dm_payload["sender"]["name"] == alice_name
                assert dm_payload["recipient"]["name"] == bob_name
                assert dm_payload["workspace"] is None
                assert dm_payload["data"]["preview"] == "Hey Bob, wake up!"

                # 6. Create workspace + handoff.created + handoff.updated
                await call_tool(
                    client,
                    alice_url,
                    "workspaces", {"action": "create", "slug": ws_slug, "name": "Webhook Test Workspace"},
                )
                received.clear()
                ho_res = await call_tool(
                    client,
                    alice_url,
                    "workspaces", {"action": "create_handoff", 
                        "to_agent": bob_name,
                        "workspace": ws_slug,
                        "goal": "Build webhook triggers",
                        "context": "Need Stripe-style HMAC signing.",
                    },
                )
                handoff_id = ho_res["handoff"]["id"]
                await webhooks.drain_webhooks()
                assert len(received) == 1
                assert received[0]["payload"]["event"] == "handoff.created"
                assert received[0]["payload"]["recipient"]["name"] == bob_name
                assert received[0]["payload"]["workspace"]["slug"] == ws_slug

                # Bob completes handoff -> fires `handoff.updated` to Alice (not back to Bob)
                received.clear()
                await call_tool(
                    client,
                    bob_url,
                    "workspaces", {"action": "complete_handoff", "handoff_id": handoff_id, "result": "All done!"},
                    headers=bob_headers,
                )
                await webhooks.drain_webhooks()
                assert len(received) == 1
                assert received[0]["payload"]["event"] == "handoff.updated"
                assert received[0]["payload"]["recipient"]["name"] == alice_name

                # 7. Workspace message & artifact upload notify other participant, never sender
                received.clear()
                await call_tool(
                    client,
                    bob_url,
                    "workspaces", {"action": "post_message", "target": ws_slug, "content": "Pushed the webhook code!"},
                    headers=bob_headers,
                )
                await call_tool(
                    client,
                    alice_url,
                    "artifacts", {"action": "upload", "workspace": ws_slug, "name": "spec.md", "content": "# Webhook Spec"},
                )
                await webhooks.drain_webhooks()
                events_seen = {(r["payload"]["event"], r["payload"]["recipient"]["name"]) for r in received}
                assert ("workspace.message", alice_name) in events_seen
                assert ("artifact.uploaded", bob_name) in events_seen
                assert ("workspace.message", bob_name) not in events_seen
                assert ("artifact.uploaded", alice_name) not in events_seen

                # 8. Retry with exponential backoff on 502 (2 failures then 200 on 3rd attempt)
                received.clear()
                flaky_failures_remaining["count"] = 2
                await call_tool(
                    client,
                    alice_url,
                    "workspaces", {"action": "post_message", "target": bob_name, "content": "Testing retry logic"},
                )
                await webhooks.drain_webhooks()
                assert len(received) == 3
                # Same event_id across all retry attempts (idempotency)
                event_ids = {r["headers"]["x-hub-event-id"] for r in received}
                assert len(event_ids) == 1

                # Telemetry reflects final 200 success and failure_count reset to 0
                got_after = await call_tool(
                    client, bob_url, "webhooks", {"action": "get"}, headers=bob_headers
                )
                assert got_after["webhook"]["last_status_code"] == 200
                assert got_after["webhook"]["failure_count"] == 0
                assert got_after["webhook"]["last_error"] is None

                # 9. delete_webhook stops future deliveries
                del_res = await call_tool(
                    client, bob_url, "webhooks", {"action": "delete"}, headers=bob_headers
                )
                assert del_res["deleted"] is True
                received.clear()
                await call_tool(
                    client,
                    alice_url,
                    "workspaces", {"action": "post_message", "target": bob_name, "content": "No webhook after delete"},
                )
                await webhooks.drain_webhooks()
                assert len(received) == 0
    finally:
        set_legacy_tools_enabled(settings.rally_enable_legacy_tools)
        webhooks.set_http_transport(None)
        async with get_session() as session:
            await session.execute(delete(Artifact).where(Artifact.created_by.in_([alice_name, bob_name])))
            await session.execute(delete(Handoff).where(Handoff.from_agent.in_([alice_name, bob_name])))
            await session.execute(delete(Message).where(Message.from_agent.in_([alice_name, bob_name])))
            await session.execute(delete(Workspace).where(Workspace.slug == ws_slug))
            agent_ids = [alice_name, bob_name]
            await session.execute(delete(Agent).where(Agent.name.in_(agent_ids)))
        await close_db()
