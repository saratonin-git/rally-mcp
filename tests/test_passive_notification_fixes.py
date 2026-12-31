"""Regression tests for passive unread notifications."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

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
