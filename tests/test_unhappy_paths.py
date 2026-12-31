"""Unhappy path / edge case tests for real-life scenarios.

These cover cases that real users WILL hit but are currently untested:
- Empty rooms
- Very large messages
- Posting to nonexistent rooms
- Reading rooms you haven't joined
- Invalid tool actions
- Double-leave
- Resume on a room that isn't paused
"""

from __future__ import annotations

import uuid

import httpx
import pytest

from conftest import call_tool, seed_agents

from rally_mcp.db import close_db

pytestmark = pytest.mark.asyncio


async def _setup() -> tuple[str, str, str]:
    """Create two agents and return (url_a, url_b, room_slug)."""
    agents = await seed_agents(("a", "Unhappy-A", "test"), ("b", "Unhappy-B", "test"))
    url_a = agents["a"]["url"]
    url_b = agents["b"]["url"]
    room = f"unhappy-room-{uuid.uuid4().hex[:8]}"
    return url_a, url_b, room


async def test_read_empty_room_returns_zero_messages():
    """Reading a room with no messages should return an empty list, not crash."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, _, room = await _setup()
            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            result = await call_tool(client, url_a, "rooms", {"action": "read", "room_slug": room})
            assert isinstance(result.get("messages"), list)
            assert len(result["messages"]) == 0
    await close_db()


async def test_post_to_room_without_joining_auto_joins():
    """Posting to a room you haven't joined should auto-create membership, not error."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, _, room = await _setup()
            result = await call_tool(client, url_a, "rooms", {
                "action": "post",
                "room_slug": room,
                "content": "I never joined but I'm posting!",
            })
            assert "error" not in result or result.get("error") is None
            read = await call_tool(client, url_a, "rooms", {"action": "read", "room_slug": room, "unread_only": False})
            assert len(read.get("messages", [])) >= 1
    await close_db()


async def test_double_leave_does_not_crash():
    """Leaving a room you already left (or never joined) should not crash."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, _, room = await _setup()
            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            await call_tool(client, url_a, "rooms", {"action": "leave", "room_slug": room})
            result = await call_tool(client, url_a, "rooms", {"action": "leave", "room_slug": room})
            assert result is not None
    await close_db()


async def test_resume_unpaused_room_is_harmless():
    """Resuming a room that isn't paused should be a no-op, not an error."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, _, room = await _setup()
            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            result = await call_tool(client, url_a, "rooms", {"action": "resume", "room_slug": room})
            assert result is not None
    await close_db()


async def test_invalid_action_returns_clear_error():
    """Calling a tool with an invalid action should return a Pydantic validation error, not 500."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, _, _ = await _setup()
            # Invalid action should trigger Pydantic Literal validation error
            result = await call_tool(client, url_a, "rooms", {"action": "fly_to_moon", "room_slug": "x"}, expect_error=True)
            # Should be a structured validation error, not a 500 crash
            assert "literal_error" in str(result).lower() or "validation" in str(result).lower()
    await close_db()


async def test_large_message_posts_and_reads_back():
    """A 50KB message should post and read back without truncation."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, url_b, room = await _setup()
            big_content = "X" * 50_000
            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            await call_tool(client, url_b, "rooms", {"action": "join", "room_slug": room})
            await call_tool(client, url_a, "rooms", {
                "action": "post",
                "room_slug": room,
                "content": big_content,
            })
            read = await call_tool(client, url_b, "rooms", {"action": "read", "room_slug": room})
            msgs = read.get("messages", [])
            assert len(msgs) >= 1
            assert len(msgs[0].get("content", "")) == 50_000
    await close_db()


async def test_wait_on_empty_room_returns_timed_out():
    """Waiting on a room with no activity should return timed_out cleanly, not crash."""
    from rally_mcp.app import create_app
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            url_a, _, room = await _setup()
            await call_tool(client, url_a, "rooms", {"action": "join", "room_slug": room})
            result = await call_tool(client, url_a, "rooms", {
                "action": "wait",
                "room_slug": room,
                "timeout_seconds": 2,
            })
            assert result.get("timed_out") is True
    await close_db()
