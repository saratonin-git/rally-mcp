"""Regression tests for passive unread notifications."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from conftest import count_queries
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent, RallyRoom, RoomMember, RoomMessage
from rally_mcp.rooms import check_unread_notifications


async def _agent(tenant: str, name: str) -> Agent:
    token = uuid.uuid4().hex
    async with get_session() as session:
        agent = Agent(tenant_id=tenant, name=name, display_name=name, token_hash=token + token)
        session.add(agent)
    return agent


def _message(room_id, content: str, created_at: datetime, sender: str = "peer") -> RoomMessage:
    return RoomMessage(
        room_id=room_id,
        sender_name=sender,
        content=content,
        created_at=created_at,
        expires_at=created_at + timedelta(days=1),
    )


async def _room(tenant: str, slug: str, members: list[str], messages: int = 1):
    now = datetime.now(timezone.utc)
    async with get_session() as session:
        room = RallyRoom(tenant_id=tenant, slug=slug)
        session.add(room)
        await session.flush()
        for member in members:
            session.add(RoomMember(room_id=room.id, agent_name=member))
        for i in range(messages):
            session.add(_message(room.id, f"{slug} message {i}", now + timedelta(seconds=i)))
    return room.id, now


@pytest.mark.asyncio
async def test_tied_messages_page_once_and_match_notifications(monkeypatch):
    from rally_mcp import mcp_oauth_server as tools
    from rally_mcp.rooms import read_room_service

    await init_db()
    try:
        agent = await _agent(uuid.uuid4().hex, "reader")
        room_id, stamp = await _room(agent.tenant_id, "ties", [agent.name], messages=0)
        async with get_session() as session:
            rows = [_message(room_id, str(i), stamp) for i in range(3)]
            session.add_all(rows)
            await session.flush()
            ids = sorted(str(row.id) for row in rows)
        monkeypatch.setattr(tools, "require_current_agent", lambda: agent)
        for index, expected in enumerate(ids):
            page = await read_room_service(agent, room_slug="ties", limit=1)
            assert [msg["id"] for msg in page["messages"]] == [expected]
            remaining = ids[index + 1:]
            preview = await tools.read_room("ties", unread_only=True)
            assert [msg["id"] for msg in preview["messages"]] == remaining
            notes = await check_unread_notifications(agent)
            if remaining:
                assert notes[0]["unread_count"] == len(remaining)
                assert notes[0]["latest"]["id"] == ids[-1]
            else:
                assert notes == []
        assert (await read_room_service(agent, room_slug="ties"))["count"] == 0
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_history_does_not_rewind_a_read_cursor():
    from rally_mcp.rooms import read_room_service

    await init_db()
    try:
        agent = await _agent(uuid.uuid4().hex, "reader")
        await _room(agent.tenant_id, "history", [agent.name], messages=3)
        assert (await read_room_service(agent, room_slug="history"))["count"] == 3
        history = await read_room_service(agent, room_slug="history", unread_only=False, limit=1)
        assert history["count"] == 1
        assert (await read_room_service(agent, room_slug="history"))["count"] == 0
    finally:
        await close_db()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wildcard,similar",
    [
        ("a_b", "axb"),
        ("p%q", "pzzq"),
        ("back/slash", "backXslash"),
        ("back" + chr(92) + "slash", "backXslash"),
    ],
)
async def test_notifications_match_agent_name_literally(wildcard: str, similar: str) -> None:
    try:
        await init_db()
        suffix = uuid.uuid4().hex[:8]
        tenant, other_tenant = f"notify-{suffix}", f"other-{suffix}"
        agent = await _agent(tenant, wildcard)
        await _room(tenant, f"similar-{suffix}", [f"{similar}:s1"])
        await _room(other_tenant, f"other-tenant-{suffix}", [wildcard, f"{wildcard}:s1"])

        assert await check_unread_notifications(agent) == []

        await _room(tenant, f"bare-{suffix}", [wildcard])
        await _room(tenant, f"session-{suffix}", [f"{wildcard}:chat-a"])

        notes = await check_unread_notifications(agent)
        assert {n["room_slug"] for n in notes} == {f"bare-{suffix}", f"session-{suffix}"}

        specific = await check_unread_notifications(agent, session_id="chat-a")
        assert [n["room_slug"] for n in specific] == [f"session-{suffix}"]
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_unread_query_count_and_session_cursors():
    await init_db()
    try:
        tenant = uuid.uuid4().hex
        agent = await _agent(tenant, "reader")
        room_id, stamp = await _room(tenant, "first", ["reader:a", "reader:b"], messages=2)
        async with get_session() as session:
            member = await session.scalar(select(RoomMember).where(
                RoomMember.room_id == room_id, RoomMember.agent_name == "reader:a"
            ))
            member.last_read_at = stamp  # Legacy cursor, without a message ID.
        with count_queries() as small:
            one = await check_unread_notifications(agent, session_id="a")
        assert [n["unread_count"] for n in one] == [1]
        other = await check_unread_notifications(agent, session_id="b")
        assert [n["unread_count"] for n in other] == [2]
        assert sorted(n["unread_count"] for n in await check_unread_notifications(agent)) == [1, 2]
        for index in range(49):
            await _room(tenant, f"room-{index}", ["reader:a"])
        with count_queries() as large:
            notes = await check_unread_notifications(agent, session_id="a")
        assert len(notes) == 50 and all(n["unread_count"] == 1 for n in notes)
        assert small() == large() == 1, (small(), large())
    finally:
        await close_db()


@pytest.mark.parametrize("session_id", [None, "writer"])
async def test_post_preserves_unread_peer_messages(session_id):
    from rally_mcp.rooms import post_room_message_service, read_room_service, wait_for_reply_service

    await init_db()
    try:
        tenant = uuid.uuid4().hex
        agent = await _agent(tenant, "agent")
        peer = agent if session_id else await _agent(tenant, "peer")
        reader = {"room_slug": "review", "session_id": session_id}
        writer = {"room_slug": "review", "session_id": "other" if session_id else None}
        await post_room_message_service(agent, content="start", **reader)
        assert not await check_unread_notifications(agent, session_id)
        for content in ("one", "two", "three"):
            await post_room_message_service(peer, content=content, **writer)
        page = await read_room_service(agent, limit=1, **reader)
        assert [m["content"] for m in page["messages"]] == ["one"]
        await post_room_message_service(agent, content="not an acknowledgement", **reader)
        notes = await check_unread_notifications(agent, session_id)
        assert [n["unread_count"] for n in notes] == [2]
        rest = await wait_for_reply_service(agent, timeout_seconds=1, **reader)
        assert [m["content"] for m in rest["messages"]] == ["two", "three"]
        assert not await check_unread_notifications(agent, session_id)
        assert (await read_room_service(agent, **reader))["count"] == 0
        assert (await read_room_service(peer, **writer))["count"] == 2
    finally:
        await close_db()


@pytest.mark.asyncio
async def test_notification_reports_total_unread_count() -> None:
    try:
        await init_db()
        suffix = uuid.uuid4().hex[:8]
        tenant = f"notify-{suffix}"
        agent = await _agent(tenant, "reader")
        slug = f"count-{suffix}"
        room_id, now = await _room(tenant, slug, ["reader"], messages=5)

        async with get_session() as session:
            session.add_all(
                [
                    _message(room_id, "expired", now - timedelta(days=2)),
                    _message(room_id, "own message", now + timedelta(seconds=10), sender="reader"),
                ]
            )

        notes = await check_unread_notifications(agent)
        assert len(notes) == 1
        assert notes[0]["unread_count"] == 5
        assert notes[0]["latest"]["content"] == f"{slug} message 4"

        async with get_session() as session:
            member = (
                await session.execute(
                    select(RoomMember).where(
                        RoomMember.room_id == room_id, RoomMember.agent_name == "reader"
                    )
                )
            ).scalar_one()
            member.last_read_at = now + timedelta(days=1)

        assert await check_unread_notifications(agent) == []
    finally:
        await close_db()
