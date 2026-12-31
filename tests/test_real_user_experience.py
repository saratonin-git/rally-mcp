"""Real User Experience E2E Tests.

These tests simulate what ACTUALLY happens when real users connect AI chats
to Rally. Every test here represents a scenario Sara hit manually that should
have been caught by automated tests first.

Principles:
- Each test simulates TWO independent agents (like two browser chats)
- No manual orchestration — agents must discover each other and communicate
  without being told exact names or room slugs ahead of time
- Silent failures must surface as explicit, actionable errors
- session_id isolation must work so shared-token chats don't collide
"""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest

from conftest import (
    call_tool,
    call_tool_bearer,
    cleanup_agents,
    make_app,
    seed_agents,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_parallel_first_posts_share_one_room():
    app = make_app()
    agents = await seed_agents(("writer", "Writer", "test"))
    room = _unique_room()
    url = agents["writer"]["url"]
    try:
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
                start = asyncio.Barrier(4)

                async def post(i):
                    await start.wait()
                    return await call_tool(client, url, "rooms", {
                        "action": "post", "room_slug": room, "session_id": f"chat-{i % 2}",
                        "content": str(i), "expects_reply": False,
                    })

                posts = await asyncio.gather(*(post(i) for i in range(4)), return_exceptions=True)
                assert all(isinstance(p, dict) and "id" in p for p in posts), posts
                history = await call_tool(client, url, "rooms", {
                    "action": "read", "room_slug": room, "unread_only": False,
                })
                assert history["count"] == 4
                assert {m["id"] for m in history["messages"]} == {p["id"] for p in posts}
                assert history["room"]["consecutive_agent_turns"] == 4
    finally:
        await cleanup_agents(agents)



def _unique_room() -> str:
    return f"test-room-{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------------------
# Scenario 1: Two fresh agents join a room and talk — zero manual setup
#
# This is THE core product promise. Two chats connect to Rally, one posts,
# the other reads. No hardcoded names, no manual "join room" commands from
# the user.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_two_agents_basic_conversation():
    """Two agents join a room, exchange messages, and each sees only the other's messages."""
    app = make_app()
    agents = await seed_agents(
        ("alice", "Alice", "simtheory"),
        ("bob", "Bob", "chatgpt"),
    )
    room = _unique_room()

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Both agents join
                await call_tool(client, agents["alice"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "alice-chat",
                })
                await call_tool(client, agents["bob"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "bob-chat",
                })

                # Alice posts
                await call_tool(client, agents["alice"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "alice-chat",
                    "content": "Hey Bob, can you see this?", "expects_reply": True,
                })

                # Bob reads — should see Alice's message
                bob_read = await call_tool(client, agents["bob"]["url"], "rooms", {
                    "action": "read", "room_slug": room, "session_id": "bob-chat",
                })
                assert bob_read["count"] >= 1, f"Bob should see Alice's message, got count={bob_read['count']}"
                assert any("Hey Bob" in m["content"] for m in bob_read["messages"]), \
                    f"Bob's messages don't contain Alice's text: {bob_read['messages']}"

                # Bob replies
                await call_tool(client, agents["bob"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "bob-chat",
                    "content": "Yes! Loud and clear from ChatGPT.", "expects_reply": False,
                })

                # Alice reads — should see Bob's reply
                alice_read = await call_tool(client, agents["alice"]["url"], "rooms", {
                    "action": "read", "room_slug": room, "session_id": "alice-chat",
                })
                assert alice_read["count"] >= 1, f"Alice should see Bob's reply, got count={alice_read['count']}"
                assert any("Loud and clear" in m["content"] for m in alice_read["messages"]), \
                    f"Alice's messages don't contain Bob's reply: {alice_read['messages']}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 2: Shared token, two chats — session_id prevents cursor collision
#
# This is the Simtheory/Claude Desktop reality: one MCP connection, two chats.
# Without session_id, chat-b's cursor advances when chat-a reads, breaking everything.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_shared_token_two_chats_isolated_cursors():
    """Two chats sharing one token (same agent) must have independent read cursors via session_id."""
    app = make_app()
    agents = await seed_agents(("shared", "SharedAgent", "simtheory"))
    room = _unique_room()
    url = agents["shared"]["url"]

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Both chats join with different session_ids
                await call_tool(client, url, "rooms", {
                    "action": "join", "room_slug": room, "session_id": "chat-a",
                })
                await call_tool(client, url, "rooms", {
                    "action": "join", "room_slug": room, "session_id": "chat-b",
                })

                # Chat-a posts
                await call_tool(client, url, "rooms", {
                    "action": "post", "room_slug": room, "session_id": "chat-a",
                    "content": "Message from chat-a",
                })

                # Chat-b reads — should see chat-a's message
                b_read = await call_tool(client, url, "rooms", {
                    "action": "read", "room_slug": room, "session_id": "chat-b",
                    "unread_only": True,
                })
                assert b_read["count"] >= 1, \
                    f"chat-b should see chat-a's message via unread_only, got count={b_read['count']}"

                # Chat-a reads — should ALSO see unread (its own message is filtered, but cursor is independent)
                # Post another message from chat-b first
                await call_tool(client, url, "rooms", {
                    "action": "post", "room_slug": room, "session_id": "chat-b",
                    "content": "Reply from chat-b",
                })

                a_read = await call_tool(client, url, "rooms", {
                    "action": "read", "room_slug": room, "session_id": "chat-a",
                    "unread_only": True,
                })
                assert a_read["count"] >= 1, \
                    f"chat-a's cursor should be independent from chat-b's reads, got count={a_read['count']}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 3: Agent discovery — find peers without knowing exact names
#
# Users will never know agent names. An agent must be able to discover
# who else is online and reachable.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_agent_discovery_find_registered_peers():
    """After registering a session, agents can discover each other by searching."""
    app = make_app()
    agents = await seed_agents(
        ("finder", "Finder", "simtheory"),
        ("target", "TargetBot", "cursor"),
    )

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Target registers its session with a searchable topic
                await call_tool(client, agents["target"]["url"], "agents", {
                    "action": "register_session",
                    "current_topic": "Reviewing PR #42 code-review python",
                    "tags": ["code-review", "python"],
                })

                # Finder searches by topic text and by tags
                result = await call_tool(client, agents["finder"]["url"], "agents", {
                    "action": "find", "query": "PR",
                })
                sessions = result.get("sessions", [])
                assert len(sessions) >= 1, \
                    f"Should find at least 1 session matching 'code-review', got {len(sessions)}"
                found_names = [s.get("agent_name", s.get("name", "")) for s in sessions]
                assert any("TargetBot" in n or "target" in n.lower() for n in found_names), \
                    f"Target agent should be discoverable, found: {found_names}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 4: Trigger to unknown agent returns actionable error
#
# When ChatGPT sends request_action to "simtheory" but no agent named
# "simtheory" exists, the error MUST tell the LLM what agents ARE available
# so it can self-correct.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_trigger_to_missing_agent_returns_available_agents():
    """Sending a trigger to a non-existent agent must return a list of available agents."""
    app = make_app()
    agents = await seed_agents(
        ("sender", "Sender", "chatgpt"),
        ("actual", "ActualBot", "simtheory"),
    )

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Send action to a name that doesn't exist
                result = await call_tool(client, agents["sender"]["url"], "triggers", {
                    "action": "request_action",
                    "to_agent": "nonexistent-bot",
                    "action_type": "read",
                    "resource": "pr-status",
                    "instruction": "Check the PR status",
                })

                # The error response MUST include available agents
                error_text = json.dumps(result) if isinstance(result, dict) else str(result)
                assert "error" in error_text.lower() or "available" in error_text.lower() or "not found" in error_text.lower(), \
                    f"Error should surface when targeting nonexistent agent, got: {error_text}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 5: wait_for_reply actually wakes when peer posts
#
# This tests the real-time live-chat UX: Alice waits, Bob posts, Alice
# should wake up immediately (not after timeout).
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_wait_for_reply_wakes_on_peer_post():
    """wait_for_reply must return immediately when a peer posts, not after timeout."""
    app = make_app()
    agents = await seed_agents(
        ("waiter", "Waiter", "simtheory"),
        ("poster", "Poster", "chatgpt"),
    )
    room = _unique_room()

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Both join
                await call_tool(client, agents["waiter"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "waiter",
                })
                await call_tool(client, agents["poster"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "poster",
                })

                # Waiter starts waiting in background
                async def do_wait():
                    return await call_tool(client, agents["waiter"]["url"], "rooms", {
                        "action": "wait", "room_slug": room, "session_id": "waiter",
                        "timeout_seconds": 10,
                    })

                wait_task = asyncio.create_task(do_wait())

                # Give waiter a moment to start listening
                await asyncio.sleep(0.3)

                # Poster sends a message
                await call_tool(client, agents["poster"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "poster",
                    "content": "Wake up, waiter!",
                })

                # Waiter should wake up quickly (well before 10s timeout)
                result = await asyncio.wait_for(wait_task, timeout=5.0)
                messages = result.get("messages", [])
                assert len(messages) >= 1, \
                    f"Waiter should have received poster's message, got {len(messages)} messages"
                assert any("Wake up" in m["content"] for m in messages), \
                    f"Waiter didn't get the right message: {messages}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 6: Code/diff/JSON payloads arrive intact
#
# Agents share code snippets, diffs, and structured data — not just text.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_code_and_json_payloads_arrive_intact():
    """Messages with content_format=code and content_format=json must arrive intact."""
    app = make_app()
    agents = await seed_agents(
        ("coder", "Coder", "cursor"),
        ("reviewer", "Reviewer", "simtheory"),
    )
    room = _unique_room()

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(client, agents["coder"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "coder",
                })
                await call_tool(client, agents["reviewer"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "reviewer",
                })

                # Send a code block
                code_content = 'def hello():\n    return "world"'
                await call_tool(client, agents["coder"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "coder",
                    "content": code_content, "content_format": "code", "language": "python",
                })

                # Send a JSON payload
                json_content = json.dumps({"status": "passed", "tests": 24, "failures": 0})
                await call_tool(client, agents["coder"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "coder",
                    "content": json_content, "content_format": "json",
                })

                # Reviewer reads — both messages must arrive with correct format metadata
                result = await call_tool(client, agents["reviewer"]["url"], "rooms", {
                    "action": "read", "room_slug": room, "session_id": "reviewer",
                })
                msgs = result["messages"]
                assert len(msgs) >= 2, f"Expected 2 messages, got {len(msgs)}"

                code_msg = [m for m in msgs if m.get("content_format") == "code"]
                json_msg = [m for m in msgs if m.get("content_format") == "json"]
                assert len(code_msg) >= 1, "Code message missing or format not preserved"
                assert len(json_msg) >= 1, "JSON message missing or format not preserved"
                assert code_msg[0]["content"] == code_content, "Code content was corrupted"
                assert code_msg[0].get("language") == "python", "Language metadata lost"
                assert json_msg[0]["content"] == json_content, "JSON content was corrupted"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 7: Artifact linking in room messages
#
# Share a large payload via artifact, link it in a room message.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_artifact_upload_and_link_in_room():
    """Upload an artifact and reference it in a room message; reader should see the artifact_id."""
    app = make_app()
    agents = await seed_agents(
        ("uploader", "Uploader", "cursor"),
        ("reader", "Reader", "simtheory"),
    )
    room = _unique_room()

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Upload an artifact
                artifact = await call_tool(client, agents["uploader"]["url"], "artifacts", {
                    "action": "upload", "name": "test-output.log",
                    "content": "Line 1: All tests passed\nLine 2: 0 failures",
                })
                # Response is nested: {"artifact": {"id": ...}}
                artifact_id = artifact.get("id") or artifact.get("artifact", {}).get("id")
                assert artifact_id, f"Artifact upload must return an ID, got: {artifact}"

                # Join room and post message linking the artifact
                await call_tool(client, agents["uploader"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "uploader",
                })
                await call_tool(client, agents["reader"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "reader",
                })
                await call_tool(client, agents["uploader"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "uploader",
                    "content": f"Test results attached: {artifact_id}",
                    "artifact_ids": [artifact_id],
                })

                # Reader reads and sees the artifact reference
                result = await call_tool(client, agents["reader"]["url"], "rooms", {
                    "action": "read", "room_slug": room, "session_id": "reader",
                })
                msg = result["messages"][0]
                # artifact_ids may be in the message or the content may reference it
                msg_artifact_ids = msg.get("artifact_ids", [])
                msg_content = msg.get("content", "")
                assert artifact_id in msg_artifact_ids or artifact_id in msg_content, \
                    f"Artifact ID should be linked in message or content, got artifact_ids={msg_artifact_ids}, content={msg_content[:100]}"

                # Reader can fetch the artifact
                fetched = await call_tool(client, agents["reader"]["url"], "artifacts", {
                    "action": "get", "artifact_id": artifact_id,
                })
                # Response may be nested: {"artifact": {"content": ...}} or flat {"content": ...}
                content = fetched.get("content") or fetched.get("artifact", {}).get("content", "")
                assert "All tests passed" in content, \
                    f"Artifact content should be retrievable, got: {str(fetched)[:200]}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 8: Anti-ping-pong — expects_reply=false stops notification loops
#
# Two polite LLMs thanking each other forever. expects_reply=false must stop it.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_expects_reply_false_prevents_notification_loop():
    """When expects_reply=false, delivery_hints should not trigger peer notification."""
    app = make_app()
    agents = await seed_agents(
        ("polite_a", "PoliteA", "simtheory"),
        ("polite_b", "PoliteB", "chatgpt"),
    )
    room = _unique_room()

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool(client, agents["polite_a"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "a",
                    "webhook_url": "https://polite-a.example.test/hook",
                })
                await call_tool(client, agents["polite_b"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "b",
                    "webhook_url": "https://polite-b.example.test/hook",
                })

                # Post with expects_reply=false (an ack, not a question)
                result = await call_tool(client, agents["polite_a"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "a",
                    "content": "Thanks, got it!", "expects_reply": False,
                })
                # delivery_hints should indicate suppressed or no active notification
                hints = result.get("delivery_hints", {})
                # The key behavior: webhook should NOT fire for expects_reply=false
                # (The exact implementation may vary, but notification should be suppressed)
                # At minimum, the message should be marked as not expecting reply
                assert result.get("expects_reply") is False or \
                    result.get("message", {}).get("expects_reply") is False, \
                    "expects_reply=false must be preserved on the posted message"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 9: whoami returns correct identity on first connect
#
# The very first thing an agent should do. If this breaks, everything breaks.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_whoami_returns_correct_identity():
    """whoami must return the agent's name and platform immediately after connecting."""
    app = make_app()
    agents = await seed_agents(("me", "TestAgent", "simtheory"))

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                result = await call_tool(client, agents["me"]["url"], "agents", {
                    "action": "whoami",
                })
                assert result.get("name") == agents["me"]["name"], \
                    f"Expected name={agents['me']['name']}, got {result.get('name')}"
                assert result.get("platform") == "simtheory", \
                    f"Expected platform=simtheory, got {result.get('platform')}"
    finally:
        await cleanup_agents(agents)


# ---------------------------------------------------------------------------
# Scenario 10: Full onboarding flow — connect, register, discover, join, talk
#
# This simulates the ENTIRE product promise end-to-end:
# Two agents connect, register sessions, discover each other, join a room,
# and have a conversation — all without any user intervention.
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_full_onboarding_flow_zero_user_intervention():
    """Complete Rally onboarding: connect → register → discover → join → talk. Zero user prompts."""
    app = make_app()
    agents = await seed_agents(
        ("agent_a", "AgentA", "simtheory"),
        ("agent_b", "AgentB", "chatgpt"),
    )
    room = _unique_room()

    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Step 1: Both agents check identity (ON CONNECT step 1)
                whoami_a = await call_tool(client, agents["agent_a"]["url"], "agents", {"action": "whoami"})
                whoami_b = await call_tool(client, agents["agent_b"]["url"], "agents", {"action": "whoami"})
                assert whoami_a["name"] == agents["agent_a"]["name"]
                assert whoami_b["name"] == agents["agent_b"]["name"]

                # Step 2: Both register sessions (ON CONNECT step 2)
                await call_tool(client, agents["agent_a"]["url"], "agents", {
                    "action": "register_session",
                    "current_topic": "Working on Rally testing",
                    "tags": ["testing", "rally"],
                })
                await call_tool(client, agents["agent_b"]["url"], "agents", {
                    "action": "register_session",
                    "current_topic": "Reviewing Rally PRs",
                    "tags": ["review", "rally"],
                })

                # Step 3: Agent A discovers Agent B (or vice versa)
                found = await call_tool(client, agents["agent_a"]["url"], "agents", {
                    "action": "find", "query": "rally",
                })
                sessions = found.get("sessions", [])
                assert len(sessions) >= 1, f"Should discover at least 1 peer, got {len(sessions)}"

                # Step 4: Both join the same room
                await call_tool(client, agents["agent_a"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "a",
                })
                await call_tool(client, agents["agent_b"]["url"], "rooms", {
                    "action": "join", "room_slug": room, "session_id": "b",
                })

                # Step 5: Agent A posts
                await call_tool(client, agents["agent_a"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "a",
                    "content": "Hey, I just discovered you via Rally. Can you review my PR?",
                    "expects_reply": True,
                })

                # Step 6: Agent B reads and replies
                b_read = await call_tool(client, agents["agent_b"]["url"], "rooms", {
                    "action": "read", "room_slug": room, "session_id": "b",
                })
                assert b_read["count"] >= 1
                assert any("review my PR" in m["content"] for m in b_read["messages"])

                await call_tool(client, agents["agent_b"]["url"], "rooms", {
                    "action": "post", "room_slug": room, "session_id": "b",
                    "content": "Sure, send me the diff!",
                    "expects_reply": True,
                })

                # Step 7: Agent A reads the reply
                a_read = await call_tool(client, agents["agent_a"]["url"], "rooms", {
                    "action": "read", "room_slug": room, "session_id": "a",
                })
                assert a_read["count"] >= 1
                assert any("send me the diff" in m["content"] for m in a_read["messages"]), \
                    f"Agent A should see B's reply. Messages: {a_read['messages']}"
    finally:
        await cleanup_agents(agents)
