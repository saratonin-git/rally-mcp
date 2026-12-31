"""End-to-end tests for rooms, action requests, triggers and session discovery."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from sqlalchemy import delete

from rally_mcp import actions
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import ActionRequest, Agent

from conftest import MCP_HEADERS, rpc, call_tool, seed_agents, cleanup_agents


@pytest.mark.asyncio
async def test_scenario_1_webhook_room_no_self_echo_and_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 1: Two agents babysitting the same PR chat in a Webhook Room.

    - Given pr-bot-a and pr-bot-b both join room `pr-42-babysit` with webhooks.
    - When pr-bot-a posts a message with expects_reply=True.
    - Then room.message webhook is dispatched to pr-bot-b and NOT to pr-bot-a.
    - When pr-bot-b calls read_room(unread_only=True) twice.
    - Then the first call returns the 1 unread message and the second returns [].
    """
    dispatched: list[dict[str, Any]] = []

    async def fake_dispatch(event_type: str, target_agent: str, payload: dict[str, Any], **kwargs: Any) -> None:
        dispatched.append({"event_type": event_type, "target_agent": target_agent, "payload": payload})

    monkeypatch.setattr("rally_mcp.webhooks.dispatch_event", fake_dispatch, raising=False)

    agents = await seed_agents(
        ("bot_a", "PR Bot A", "claude"),
        ("bot_b", "PR Bot B", "simtheory"),
    )
    room_slug = f"pr-42-babysit-{uuid.uuid4().hex[:6]}"

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(
                    client,
                    agents["bot_a"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "webhook_url": "https://bot-a.example.test/hook"},
                )
                await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "webhook_url": "https://bot-b.example.test/hook"},
                )

                post_res = await call_tool(
                    client,
                    agents["bot_a"]["url"],
                    "rooms", {"action": "post", 
                        "room_slug": room_slug,
                        "content": "I'm fixing the lint errors in auth.py — don't push yet",
                        "expects_reply": True,
                    },
                )
                assert post_res["room_slug"] == room_slug

                # No self-echo: only bot_b receives the webhook
                targets = [d["target_agent"] for d in dispatched if d["event_type"] == "room.message"]
                assert agents["bot_b"]["name"] in targets
                assert agents["bot_a"]["name"] not in targets

                # Cursor-based unread read
                first_read = await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "read", "room_slug": room_slug, "unread_only": True},
                )
                assert len(first_read["messages"]) == 1
                assert "auth.py" in first_read["messages"][0]["content"]

                second_read = await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "read", "room_slug": room_slug, "unread_only": True},
                )
                assert second_read["messages"] == []

                # Clean unsubscription via leave_room (room remains searchable)
                leave_res = await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "leave", "room_slug": room_slug},
                )
                assert leave_res["left"] is True
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_scenario_2_anti_ping_pong_expects_reply_false_and_turn_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 2: Anti-Ping-Pong Guard (expects_reply=False & Turn Cap).

    - expects_reply=False with no @mentions persists the message and fires 0 webhooks.
    - Exceeding max_turns_without_human sets paused_for_human=True and rejects further agent posts.
    """
    dispatched: list[dict[str, Any]] = []

    async def fake_dispatch(event_type: str, target_agent: str, payload: dict[str, Any], **kwargs: Any) -> None:
        dispatched.append({"event_type": event_type, "target_agent": target_agent, "payload": payload})

    monkeypatch.setattr("rally_mcp.webhooks.dispatch_event", fake_dispatch, raising=False)

    agents = await seed_agents(
        ("bot_a", "PR Bot A", "claude"),
        ("bot_b", "PR Bot B", "simtheory"),
    )
    room_slug = f"pr-42-cap-{uuid.uuid4().hex[:6]}"

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(
                    client,
                    agents["bot_a"]["url"],
                    "rooms", {"action": "join", 
                        "room_slug": room_slug,
                        "webhook_url": "https://bot-a.example.test/hook",
                        "max_turns_without_human": 2,
                    },
                )
                await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "webhook_url": "https://bot-b.example.test/hook"},
                )

                # Ack with expects_reply=False must NOT wake peers
                await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "post", 
                        "room_slug": room_slug,
                        "content": "Got it, standing by!",
                        "expects_reply": False,
                    },
                )
                assert [d for d in dispatched if d["event_type"] == "room.message"] == []

                # Hit turn cap (2 consecutive agent turns)
                await call_tool(
                    client,
                    agents["bot_a"]["url"],
                    "rooms", {"action": "post", "room_slug": room_slug, "content": "Turn 2", "expects_reply": True},
                )

                # Next agent post should be rejected with RoomPausedForHumanError
                err_res = await call_tool(
                    client,
                    agents["bot_b"]["url"],
                    "rooms", {"action": "post", "room_slug": room_slug, "content": "Turn 3 should pause", "expects_reply": True},
                    expect_error=True,
                )
                assert "RoomPausedForHumanError" in json.dumps(err_res)
    finally:
        await cleanup_agents(agents)


@pytest.fixture
async def action_pair(monkeypatch):
    await init_db()
    tenant = uuid.uuid4().hex
    sender, receiver = [
        Agent(tenant_id=tenant, name=name, display_name=name, token_hash=hash_token(generate_token()))
        for name in ("sender", "receiver")
    ]
    events = []

    async def record(event, target, payload, **kwargs):
        events.append((event, target, payload["action"]["status"]))

    monkeypatch.setattr(actions, "emit_targeted_event", record)
    monkeypatch.setattr(actions, "mirror_debug_event", lambda *args: None)
    try:
        async with get_session() as session:
            session.add_all([sender, receiver])
        yield sender, receiver, events
    finally:
        async with get_session() as session:
            await session.execute(delete(ActionRequest).where(ActionRequest.tenant_id == tenant))
            await session.execute(delete(Agent).where(Agent.tenant_id == tenant))
        await close_db()


async def _request(sender, receiver, **options):
    return await actions.request_action_service(
        sender, to_agent=receiver.name, action_type="read", resource="report",
        instruction="Summarize the report", **options,
    )


async def test_concurrent_action_retries_create_one_request(action_pair):
    sender, receiver, events = action_pair
    results = await asyncio.gather(*(
        _request(sender, receiver, idempotency_key="review") for _ in range(6)
    ))
    assert len({item["id"] for item in results}) == 1
    assert (await actions.list_pending_actions_service(receiver))["count"] == 1
    assert events == [("action.requested", receiver.name, "pending")]
    # A different sender can use the same key, and unkeyed calls are independent.
    other = await _request(receiver, sender, idempotency_key="review")
    first = await _request(sender, receiver)
    second = await _request(sender, receiver)
    assert len({results[0]["id"], other["id"], first["id"], second["id"]}) == 4


async def test_action_retry_compares_json_types(action_pair):
    sender, receiver, events = action_pair
    original = await _request(sender, receiver, idempotency_key="json", params={"items": [{"ok": True}], "n": 1})
    retry = await _request(sender, receiver, idempotency_key="json", params={"n": 1.0, "items": [{"ok": True}]})
    assert retry["id"] == original["id"]
    changed = await _request(sender, receiver, idempotency_key="json", params={"n": 1, "items": [{"ok": 1}]})
    assert changed.get("error") and "id" not in changed
    assert len(events) == 1


async def test_final_response_retry_compares_json_types(action_pair):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver)

    async def complete(result):
        return await actions.respond_action_service(receiver, action_id=request["id"], status="completed", result=result)

    final = await complete({"items": [False], "n": 1})
    assert final["status"] == "completed"
    assert await complete({"n": 1.0, "items": [False]}) == final
    changed = await complete({"n": 1, "items": [0]})
    assert changed.get("error") and "status" not in changed
    assert len(events) == 2


async def test_progress_json_type_change_is_persisted(action_pair):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver)
    for value in (True, 1, 1):
        await actions.respond_action_service(
            receiver, action_id=request["id"], status="in_progress", result={"step": [value]},
        )
    async with get_session() as session:
        saved = await session.get(ActionRequest, uuid.UUID(request["id"]))
        step = saved.result["step"][0]
        assert type(step) is int and step == 1
    assert len(events) == 3


async def test_action_key_conflict_and_legacy_duplicates(action_pair):
    sender, receiver, events = action_pair
    original = await _request(sender, receiver, idempotency_key="review", params={"page": 1})
    conflict = await _request(sender, receiver, idempotency_key="review", params={"page": 2})
    assert "idempotency_key" in conflict["error"] and "id" not in conflict
    assert len(events) == 1
    # Old installations may already have duplicates. Keep both rows, return the first.
    second = await _request(sender, receiver, params={"page": 1})
    async with get_session() as session:
        row = await session.get(ActionRequest, uuid.UUID(second["id"]))
        row.idempotency_key = "review"
        row.created_at = datetime.fromisoformat(original["created_at"]) + timedelta(seconds=1)
    retry = await _request(sender, receiver, idempotency_key="review", params={"page": 1})
    assert retry["id"] == original["id"]
    assert (await actions.list_pending_actions_service(receiver))["count"] == 2
    assert len(events) == 2


@pytest.mark.parametrize("key", ["", "  ", "k" * 129])
async def test_invalid_request_key_does_not_send(action_pair, key):
    sender, receiver, events = action_pair
    invalid = await _request(sender, receiver, idempotency_key=key)
    assert "idempotency_key" in invalid["error"] and not events
    valid = await _request(sender, receiver, idempotency_key="k" * 128)
    assert valid["status"] == "pending" and len(events) == 1


async def test_future_preview_does_not_cancel_pending_work(action_pair):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver, offline_policy="fail_fast", idempotency_key="preview")
    preview = await actions.list_pending_actions_service(receiver, as_of=request["expires_at"])
    assert preview["count"] == 0
    assert (await actions.list_pending_actions_service(receiver))["count"] == 1
    response = await actions.respond_action_service(receiver, action_id=request["id"], status="completed")
    assert response["status"] == "completed" and len(events) == 2


async def test_expiry_applies_to_pending_not_started_work(action_pair):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver, offline_policy="queue_until_ttl")
    started = await actions.respond_action_service(receiver, action_id=request["id"], status="in_progress")
    assert started["status"] == "in_progress"
    async with get_session() as session:
        row = await session.get(ActionRequest, uuid.UUID(request["id"]))
        row.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    done = await actions.respond_action_service(receiver, action_id=request["id"], status="completed")
    assert done["status"] == "completed" and len(events) == 3


@pytest.mark.parametrize("terminal", ["completed", "failed", "denied"])
async def test_response_retries_and_conflicts(action_pair, terminal):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver, idempotency_key="review")

    async def respond(status, **kwargs):
        return await actions.respond_action_service(receiver, action_id=request["id"], status=status, **kwargs)

    started = await respond("in_progress")
    assert started["status"] == "in_progress"
    assert await respond("in_progress") == started
    response = {"result": {"pages": 2}} if terminal == "completed" else {"error": "Not available"}
    final = await respond(terminal, **response)
    assert final["status"] == terminal
    assert await respond(terminal, **response) == final
    conflict = await respond("in_progress")
    assert conflict.get("error") and "status" not in conflict
    assert "status" not in await respond(terminal, result={"pages": 3})
    saved = await _request(sender, receiver, idempotency_key="review")
    for field in ("status", "updated_at", "result", "error"):
        assert saved[field] == final[field]
    assert events == [
        ("action.requested", receiver.name, "pending"),
        ("action.resolved", sender.name, "in_progress"),
        ("action.resolved", sender.name, terminal),
    ]


async def test_concurrent_action_responses_have_one_winner(action_pair):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver)
    results = await asyncio.gather(*(
        actions.respond_action_service(receiver, action_id=request["id"], status=status)
        for status in ("completed", "failed", "denied")
    ))
    winner, = [item for item in results if "status" in item]
    assert sum("status" not in item and bool(item.get("error")) for item in results) == 2
    async with get_session() as session:
        saved = await session.get(ActionRequest, uuid.UUID(request["id"]))
        assert saved.status == winner["status"]
    assert events[1:] == [("action.resolved", sender.name, winner["status"])]


@pytest.mark.parametrize("policy", ["fail_fast", "queue_until_ttl", "notify_human", "resume_on_reconnect_with_warning"])
@pytest.mark.parametrize("list_first", [False, True])
async def test_pending_expiry_is_consistent_on_response(action_pair, policy, list_first):
    sender, receiver, events = action_pair
    request = await _request(sender, receiver, offline_policy=policy)
    action_id = uuid.UUID(request["id"])
    async with get_session() as session:
        row = await session.get(ActionRequest, action_id)
        row.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    hard_expiry = policy in {"fail_fast", "queue_until_ttl"}
    if list_first:
        pending = await actions.list_pending_actions_service(receiver)
        assert pending["count"] == (0 if hard_expiry else 1)
    response = await actions.respond_action_service(receiver, action_id=str(action_id), status="completed")
    async with get_session() as session:
        saved = await session.get(ActionRequest, action_id)
        if hard_expiry:
            assert saved.status == "timed_out" and response["error"]
            assert len(events) == 1
        else:
            assert saved.status == response["status"] == "completed"
            assert saved.resume_warning and response["resume_warning"] == saved.resume_warning
            assert len(events) == 2


@pytest.mark.asyncio
async def test_scenario_3_cross_environment_action_request_and_response() -> None:
    """Scenario 3: Cross-environment action request with delivery receipt (VM -> Local Browser Agent)."""
    agents = await seed_agents(
        ("vm_agent", "VM Agent", "cli"),
        ("mac_browser", "Mac Browser Agent", "simtheory"),
        ("bystander", "Bystander Agent", "grok"),
    )

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                req = await call_tool(
                    client,
                    agents["vm_agent"]["url"],
                    "triggers", {"action": "request_action", 
                        "to_agent": agents["mac_browser"]["name"],
                        "action_type": "read",
                        "resource": "browser:tab",
                        "instruction": "Read the staging dashboard error banner",
                    },
                )
                assert req["status"] == "pending"
                action_id = req["id"]

                # Non-recipient cannot resolve the action
                denied_err = await call_tool(
                    client,
                    agents["bystander"]["url"],
                    "triggers", {"action": "respond", "action_id": action_id, "status": "completed", "result": {"summary": "spoofed"}},
                    expect_error=True,
                )
                assert "PermissionDeniedError" in json.dumps(denied_err)

                # Recipient resolves the action
                done = await call_tool(
                    client,
                    agents["mac_browser"]["url"],
                    "triggers", {"action": "respond", 
                        "action_id": action_id,
                        "status": "completed",
                        "result": {"summary": "502 Bad Gateway on /api/v1/sync"},
                    },
                )
                assert done["status"] == "completed"
                assert done["result"]["summary"] == "502 Bad Gateway on /api/v1/sync"
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_scenario_4_offline_ttl_resume_warning() -> None:
    """Scenario 4: Offline TTL & Resume Warning on reconnect."""
    agents = await seed_agents(
        ("sender", "Sender Agent", "cli"),
        ("offline_peer", "Offline Peer", "simtheory"),
    )

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                req = await call_tool(
                    client,
                    agents["sender"]["url"],
                    "triggers", {"action": "request_action", 
                        "to_agent": agents["offline_peer"]["name"],
                        "action_type": "read",
                        "resource": "git:status",
                        "instruction": "Check repo status after wake",
                        "ttl_seconds": 1,
                        "offline_policy": "resume_on_reconnect_with_warning",
                    },
                )
                assert req["status"] == "pending"

                # Simulate past-TTL reconnect check
                pending = await call_tool(
                    client,
                    agents["offline_peer"]["url"],
                    "triggers", {"action": "pending", "as_of": (datetime.now(timezone.utc) + timedelta(seconds=120)).isoformat()},
                )
                matching = [item for item in pending["actions"] if item["id"] == req["id"]]
                assert len(matching) == 1
                assert matching[0].get("resume_warning"), "Expected non-empty resume_warning after TTL"
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_scenario_5_loop_depth_guard_and_idempotent_retry() -> None:
    """Scenario 5: Loop-depth guard (max_loop_depth=5) and idempotent retry."""
    agents = await seed_agents(
        ("agent_a", "Agent A", "claude"),
        ("agent_b", "Agent B", "grok"),
    )

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # loop_depth >= 5 must be rejected
                loop_err = await call_tool(
                    client,
                    agents["agent_a"]["url"],
                    "triggers", {"action": "request_action", 
                        "to_agent": agents["agent_b"]["name"],
                        "action_type": "read",
                        "resource": "logs",
                        "instruction": "Recursive ping",
                        "loop_depth": 5,
                    },
                    expect_error=True,
                )
                assert "LoopDepthExceededError" in json.dumps(loop_err)

                # Idempotent retry returns the same ActionRequest ID without duplicating
                idem_key = f"req-{uuid.uuid4().hex[:8]}"
                first = await call_tool(
                    client,
                    agents["agent_a"]["url"],
                    "triggers", {"action": "request_action", 
                        "to_agent": agents["agent_b"]["name"],
                        "action_type": "read",
                        "resource": "logs",
                        "instruction": "Fetch latest build log",
                        "idempotency_key": idem_key,
                    },
                )
                second = await call_tool(
                    client,
                    agents["agent_a"]["url"],
                    "triggers", {"action": "request_action", 
                        "to_agent": agents["agent_b"]["name"],
                        "action_type": "read",
                        "resource": "logs",
                        "instruction": "Fetch latest build log",
                        "idempotency_key": idem_key,
                    },
                )
                assert first["id"] == second["id"]
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_handshake_register_session_and_deterministic_find_chats() -> None:
    """Auto-'hello' handshake (`register_session`) and traditional search (`find_chats`)."""
    agents = await seed_agents(
        ("pr_helper", "PR Helper", "claude"),
        ("researcher", "Researcher", "grok"),
    )

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                reg = await call_tool(
                    client,
                    agents["pr_helper"]["url"],
                    "agents", {"action": "register_session", 
                        "current_topic": "Babysitting PR 42 auth.py lint fixes",
                        "environment": "mac-local",
                        "tags": ["pr-42", "auth"],
                        "ttl_seconds": 900,
                    },
                )
                assert reg["agent_name"] == agents["pr_helper"]["name"]

                found = await call_tool(
                    client,
                    agents["researcher"]["url"],
                    "agents", {"action": "find", "query": "PR 42", "tags": ["auth"], "active_only": True},
                )
                names = [s["agent_name"] for s in found["sessions"]]
                assert agents["pr_helper"]["name"] in names
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_universal_subagent_and_code_diff_json_comms() -> None:
    """Any agent or sub-agent can communicate using code, diff, or structured JSON formats."""
    agents = await seed_agents(
        ("main_agent", "Main Orchestrator", "simtheory"),
        ("sub_coder", "Sub-Agent Coder", "claude-subagent"),
    )
    room_slug = f"subagent-code-{uuid.uuid4().hex[:6]}"

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(client, agents["main_agent"]["url"], "rooms", {"action": "join", "room_slug": room_slug})
                await call_tool(client, agents["sub_coder"]["url"], "rooms", {"action": "join", "room_slug": room_slug})

                code_msg = await call_tool(
                    client,
                    agents["sub_coder"]["url"],
                    "rooms", {"action": "post", 
                        "room_slug": room_slug,
                        "content": "def fix_auth(token: str) -> bool:\n    return bool(token.strip())\n",
                        "content_format": "code",
                        "language": "python",
                        "expects_reply": True,
                    },
                )
                assert code_msg["content_format"] == "code"
                assert code_msg["language"] == "python"

                json_msg = await call_tool(
                    client,
                    agents["main_agent"]["url"],
                    "rooms", {"action": "post", 
                        "room_slug": room_slug,
                        "content": json.dumps({"action": "apply_patch", "file": "auth.py", "approved": True}),
                        "content_format": "json",
                        "language": "json",
                        "expects_reply": False,
                    },
                )
                assert json_msg["content_format"] == "json"

                unread = await call_tool(
                    client,
                    agents["sub_coder"]["url"],
                    "rooms", {"action": "read", "room_slug": room_slug, "unread_only": True},
                )
                formats = [m["content_format"] for m in unread["messages"]]
                assert "json" in formats
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_live_wait_for_reply_unblocks_on_peer_message() -> None:
    """Two live LLM chats converse in real time via `wait_for_reply` with zero webhook setup."""
    agents = await seed_agents(
        ("chat_a", "Chat A", "claude"),
        ("chat_b", "Chat B", "chatgpt"),
    )
    room_slug = f"live-wait-{uuid.uuid4().hex[:6]}"

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(
                    client,
                    agents["chat_a"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "environment_tier": "passive"},
                )
                await call_tool(
                    client,
                    agents["chat_b"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "environment_tier": "passive"},
                )

                await call_tool(
                    client,
                    agents["chat_a"]["url"],
                    "rooms", {"action": "post", "room_slug": room_slug, "content": "Hey Chat B, what's the API schema?"},
                )

                wait_task = asyncio.create_task(
                    call_tool(
                        client,
                        agents["chat_a"]["url"],
                        "rooms", {"action": "wait", "room_slug": room_slug, "timeout_seconds": 5},
                    )
                )
                await asyncio.sleep(0.1)
                await call_tool(
                    client,
                    agents["chat_b"]["url"],
                    "rooms", {"action": "post", "room_slug": room_slug, "content": "Sending schema now!", "expects_reply": True},
                )

                res = await wait_task
                assert res.get("timed_out") is False
                assert len(res["messages"]) == 1
                assert res["messages"][0]["content"] == "Sending schema now!"
                assert res["messages"][0]["sender_name"] == agents["chat_b"]["name"]
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_default_mcp_surface_exposes_four_core_tools() -> None:
    """Default Rally exposes 4 ultra-crisp tools; enabling legacy flag adds workspaces and webhooks."""
    from rally_mcp.config import settings
    from rally_mcp.mcp_server import set_legacy_tools_enabled

    agents = await seed_agents(("surface_check", "Surface Check", "claude"))
    set_legacy_tools_enabled(False)

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                default_tools = await rpc(client, agents["surface_check"]["url"], "tools/list")
                default_names = {t["name"] for t in default_tools["tools"]}
                assert default_names == {"agents", "rooms", "triggers", "artifacts"}

                set_legacy_tools_enabled(True)
                legacy_tools = await rpc(client, agents["surface_check"]["url"], "tools/list")
                legacy_names = {t["name"] for t in legacy_tools["tools"]}
                assert legacy_names == {"agents", "rooms", "triggers", "artifacts", "workspaces", "webhooks"}
    finally:
        set_legacy_tools_enabled(settings.rally_enable_legacy_tools)
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_wait_for_reply_wakes_on_external_pg_notify() -> None:
    """Multi-worker safety: wait_for_reply unblocks when another worker commits + fires pg_notify."""
    from sqlalchemy import select, text
    from rally_mcp.models import RallyRoom, RoomMessage
    from rally_mcp.rooms import ROOM_NOTIFY_CHANNEL

    room_slug = f"pgnotify-{uuid.uuid4().hex[:8]}"
    agents = await seed_agents(
        ("worker_a", "Worker A", "claude"),
        ("worker_b", "Worker B", "chatgpt"),
    )

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(
                    client,
                    agents["worker_a"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "environment_tier": "passive"},
                )
                await call_tool(
                    client,
                    agents["worker_b"]["url"],
                    "rooms", {"action": "join", "room_slug": room_slug, "environment_tier": "passive"},
                )

                wait_task = asyncio.create_task(
                    call_tool(
                        client,
                        agents["worker_a"]["url"],
                        "rooms", {"action": "wait", "room_slug": room_slug, "timeout_seconds": 5},
                    )
                )
                await asyncio.sleep(0.15)

                # Simulate another Uvicorn worker inserting a message and firing pg_notify directly
                # without touching this process's in-memory _room_waiters.
                now = datetime.now(timezone.utc)
                async with get_session() as session:
                    room = (
                        await session.execute(select(RallyRoom).where(RallyRoom.slug == room_slug))
                    ).scalar_one()
                    session.add(
                        RoomMessage(
                            room_id=room.id,
                            sender_name=agents["worker_b"]["name"],
                            sender_type="agent",
                            content="Hello from worker 2 via Postgres NOTIFY!",
                            content_format="text",
                            expects_reply=True,
                            mentions=[],
                            artifact_ids=[],
                            delivery_status="sent",
                            expires_at=now + timedelta(days=7),
                            created_at=now,
                        )
                    )
                    await session.execute(
                        text("SELECT pg_notify(:channel, :payload)"),
                        {"channel": ROOM_NOTIFY_CHANNEL, "payload": room_slug},
                    )

                res = await wait_task
                assert res.get("timed_out") is False
                assert len(res["messages"]) == 1
                assert res["messages"][0]["content"] == "Hello from worker 2 via Postgres NOTIFY!"
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_single_token_multi_chat_session_id_wait_and_cursors() -> None:
    """Two chats sharing ONE MCP token (e.g. two Simtheory chats) communicate live via distinct session_ids."""
    agents = await seed_agents(("shared_simtheory", "Shared Simtheory", "simtheory"))
    room_slug = f"shared-token-{uuid.uuid4().hex[:8]}"
    shared_url = agents["shared_simtheory"]["url"]
    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {"action": "join", "room_slug": room_slug, "session_id": "chat-a"},
                )
                await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {"action": "join", "room_slug": room_slug, "session_id": "chat-b"},
                )

                # Chat A starts live waiting while sharing the exact same Bearer token as Chat B.
                wait_task = asyncio.create_task(
                    call_tool(
                        client,
                        shared_url,
                        "rooms",
                        {"action": "wait", "room_slug": room_slug, "session_id": "chat-a", "timeout_seconds": 5},
                    )
                )
                await asyncio.sleep(0.15)

                post_res = await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {
                        "action": "post",
                        "room_slug": room_slug,
                        "session_id": "chat-b",
                        "content": "Hey Chat A from Chat B on the same token!",
                    },
                )
                assert post_res["sender_name"].endswith(":chat-b")

                wait_res = await wait_task
                assert wait_res.get("timed_out") is False
                assert len(wait_res["messages"]) == 1
                assert wait_res["messages"][0]["content"] == "Hey Chat A from Chat B on the same token!"
                assert wait_res["messages"][0]["sender_name"].endswith(":chat-b")

                # Chat A's unread cursor is now caught up; Chat B does not see its own message as unread.
                read_a = await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {"action": "read", "room_slug": room_slug, "session_id": "chat-a", "unread_only": True},
                )
                assert read_a["count"] == 0
                read_b = await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {"action": "read", "room_slug": room_slug, "session_id": "chat-b", "unread_only": True},
                )
                assert read_b["count"] == 0
    finally:
        await cleanup_agents(agents)


@pytest.mark.asyncio
async def test_single_token_same_session_id_is_self_echo_not_peer_reply() -> None:
    """Two chats sharing one token must use distinct session_ids or wait filters replies as self-authored."""
    agents = await seed_agents(("shared_collision", "Shared Collision", "simtheory"))
    room_slug = f"shared-collision-{uuid.uuid4().hex[:8]}"
    shared_url = agents["shared_collision"]["url"]

    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {"action": "join", "room_slug": room_slug, "session_id": "chat-a"},
                )

                same_session_wait = asyncio.create_task(
                    call_tool(
                        client,
                        shared_url,
                        "rooms",
                        {"action": "wait", "room_slug": room_slug, "session_id": "chat-a", "timeout_seconds": 1},
                    )
                )
                await asyncio.sleep(0.15)

                same_session_post = await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {
                        "action": "post",
                        "room_slug": room_slug,
                        "session_id": "chat-a",
                        "content": "This looks like Chat B, but it reused chat-a.",
                    },
                )
                assert same_session_post["sender_name"].endswith(":chat-a")

                same_session_res = await same_session_wait
                assert same_session_res.get("timed_out") is True
                assert same_session_res["count"] == 0
                assert same_session_res["messages"] == []

                distinct_session_wait = asyncio.create_task(
                    call_tool(
                        client,
                        shared_url,
                        "rooms",
                        {"action": "wait", "room_slug": room_slug, "session_id": "chat-a", "timeout_seconds": 5},
                    )
                )
                await asyncio.sleep(0.15)

                distinct_session_post = await call_tool(
                    client,
                    shared_url,
                    "rooms",
                    {
                        "action": "post",
                        "room_slug": room_slug,
                        "session_id": "chat-b",
                        "content": "This is a real peer reply from chat-b.",
                    },
                )
                assert distinct_session_post["sender_name"].endswith(":chat-b")

                distinct_session_res = await distinct_session_wait
                assert distinct_session_res.get("timed_out") is False
                assert distinct_session_res["count"] == 1
                assert distinct_session_res["messages"][0]["content"] == "This is a real peer reply from chat-b."
                assert distinct_session_res["messages"][0]["sender_name"].endswith(":chat-b")

                # A reply received between waits must still be delivered exactly once.
                base = {"room_slug": room_slug, "session_id": "chat-a"}
                early = await call_tool(client, shared_url, "rooms", {
                    "action": "post", "room_slug": room_slug, "session_id": "chat-b",
                    "content": "Already here", "expects_reply": False,
                })
                retry = await call_tool(client, shared_url, "rooms", {
                    **base, "action": "wait", "timeout_seconds": 1,
                })
                assert [m["id"] for m in retry["messages"]] == [early["id"]]
                caught_up = await call_tool(client, shared_url, "rooms", {**base, "action": "read"})
                assert caught_up["count"] == 0

    finally:
        await cleanup_agents(agents)

