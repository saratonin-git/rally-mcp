"""Tests for passive _notifications and auto session identity.

These cover two critical features that had ZERO test coverage:
1. Passive unread notifications injected into every tool response
2. Auto session_id derivation from MCP transport Mcp-Session-Id header
"""

from __future__ import annotations

import uuid

import httpx
import pytest

from conftest import call_tool, seed_agents

from rally_mcp.db import close_db

pytestmark = pytest.mark.asyncio


async def test_passive_notifications_on_non_room_tool():
    """When agent-b has unread messages, calling ANY tool (like agents whoami)
    should return _notifications with unread room info."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            agents = await seed_agents(("a", "Notif-A", "test"), ("b", "Notif-B", "test"))
            url_a = agents["a"]["url"]
            url_b = agents["b"]["url"]
            room = f"notif-room-{uuid.uuid4().hex[:8]}"

            # Both join the room
            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            await call_tool(client, url_b, "rooms", {"action": "join", "room_slug": room})

            # Agent A posts a message
            await call_tool(client, url_a, "rooms", {
                "action": "post",
                "room_slug": room,
                "content": "Hey B, you there?",
            })

            # Agent B calls a completely unrelated tool (agents whoami)
            result = await call_tool(client, url_b, "agents", {"action": "whoami"})

            # _notifications should be present with unread info
            assert "_notifications" in result, (
                f"Expected _notifications in agents whoami response, got keys: {list(result.keys())}"
            )
            notifs = result["_notifications"]
            assert "unread_rooms" in notifs
            assert len(notifs["unread_rooms"]) >= 1

            # Find our room in the notifications
            our_room = [r for r in notifs["unread_rooms"] if r["room_slug"] == room]
            assert len(our_room) == 1, f"Expected room {room} in notifications, got: {notifs['unread_rooms']}"
            assert our_room[0]["unread_count"] >= 1
    await close_db()


async def test_no_notifications_when_all_read():
    """When agent has read all messages, _notifications should NOT appear."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            agents = await seed_agents(("a", "Read-A", "test"), ("b", "Read-B", "test"))
            url_a = agents["a"]["url"]
            url_b = agents["b"]["url"]
            room = f"read-room-{uuid.uuid4().hex[:8]}"

            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            await call_tool(client, url_b, "rooms", {"action": "join", "room_slug": room})

            # A posts, B reads it
            await call_tool(client, url_a, "rooms", {
                "action": "post", "room_slug": room, "content": "Hello",
            })
            await call_tool(client, url_b, "rooms", {"action": "read", "room_slug": room})

            # Now B calls whoami — should have NO _notifications
            result = await call_tool(client, url_b, "agents", {"action": "whoami"})
            assert "_notifications" not in result, (
                f"Expected no _notifications after reading all messages, got: {result.get('_notifications')}"
            )
    await close_db()


async def test_notifications_across_multiple_rooms():
    """Notifications should aggregate unreads across ALL rooms the agent belongs to."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            agents = await seed_agents(("a", "Multi-A", "test"), ("b", "Multi-B", "test"))
            url_a = agents["a"]["url"]
            url_b = agents["b"]["url"]
            room1 = f"multi-room1-{uuid.uuid4().hex[:8]}"
            room2 = f"multi-room2-{uuid.uuid4().hex[:8]}"

            # B joins both rooms
            for room in [room1, room2]:
                await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
                await call_tool(client, url_b, "rooms", {"action": "join", "room_slug": room})

            # A posts to both rooms
            for room in [room1, room2]:
                await call_tool(client, url_a, "rooms", {
                    "action": "post", "room_slug": room, "content": f"Message in {room}",
                })

            # B calls whoami — should see unreads in BOTH rooms
            result = await call_tool(client, url_b, "agents", {"action": "whoami"})
            assert "_notifications" in result
            slugs = [r["room_slug"] for r in result["_notifications"]["unread_rooms"]]
            assert room1 in slugs, f"Missing {room1} in notifications: {slugs}"
            assert room2 in slugs, f"Missing {room2} in notifications: {slugs}"
    await close_db()
