"""Tests for event-driven wait_for_reply, expired-message pruning, per-tenant quotas and the turn-pause cap."""

from __future__ import annotations

import asyncio
import time
import uuid
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import func, select, update

from conftest import call_tool_bearer
from rally_mcp import rooms
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import get_session, init_db
from rally_mcp.mcp_server import set_legacy_tools_enabled
from rally_mcp.models import ActionRequest, Agent, Artifact, RallyRoom, RoomMessage
from rally_mcp.rooms import (
    _utcnow,
    post_room_message_service,
    prune_expired_room_messages,
    start_room_listener,
    stop_room_listener,
    wait_for_reply_service,
)
from test_oauth import _complete_oauth_login, _register_client, _reset_db_pool, oauth_env  # noqa: F401


async def _seed(tenant_id: str, name: str) -> tuple[Agent, str]:
    token = generate_token()
    async with get_session() as session:
        agent = Agent(
            tenant_id=tenant_id,
            name=name,
            display_name=name,
            platform="mcp",
            capabilities=[],
            description=name,
            token_hash=hash_token(token),
        )
        session.add(agent)
        await session.flush()
        await session.refresh(agent)
        session.expunge(agent)
    return agent, token


async def _count_messages(room_slug: str, tenant_id: str) -> int:
    async with get_session() as session:
        return (
            await session.execute(
                select(func.count(RoomMessage.id))
                .join(RallyRoom, RallyRoom.id == RoomMessage.room_id)
                .where(RallyRoom.tenant_id == tenant_id, RallyRoom.slug == room_slug)
            )
        ).scalar_one()


# ---------------------------------------------------------------------------
# wait_for_reply: LISTEN/NOTIFY wake-up, fallback poll, per-tenant waiter cap
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_legacy_wait_wakes_on_notify_before_fallback_poll(monkeypatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"wait-{suffix}"
    slug = f"wait-room-{suffix}"
    a, _ = await _seed(tenant, f"alice-{suffix}")
    b, _ = await _seed(tenant, f"bob-{suffix}")
    # Fallback poll far beyond the wait, so only a notification can wake the waiter quickly.
    monkeypatch.setattr(settings, "rally_wait_fallback_poll_seconds", 30.0)
    await start_room_listener()
    try:
        async def reply_later() -> None:
            await asyncio.sleep(0.7)
            await post_room_message_service(b, room_slug=slug, content="pong", session_id="b")

        task = asyncio.create_task(reply_later())
        started = time.monotonic()
        res = await wait_for_reply_service(a, room_slug=slug, session_id="a", timeout_seconds=8)
        elapsed = time.monotonic() - started
        await task
        assert res["timed_out"] is False, res
        assert res["messages"][0]["content"] == "pong"
        assert elapsed < 4.0, f"wait took {elapsed:.2f}s; notification did not wake it"
        assert not rooms._tenant_waiters.get(tenant)
        assert not any(slug in k for k in rooms._room_waiters)
    finally:
        await stop_room_listener()


@pytest.mark.asyncio
async def test_legacy_wait_times_out_and_releases_slot(monkeypatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"wait-to-{suffix}"
    a, _ = await _seed(tenant, f"alice-{suffix}")
    monkeypatch.setattr(settings, "rally_wait_fallback_poll_seconds", 0.5)
    started = time.monotonic()
    res = await wait_for_reply_service(a, room_slug=f"quiet-{suffix}", session_id="a", timeout_seconds=2)
    elapsed = time.monotonic() - started
    assert res["timed_out"] is True
    assert 1.5 <= elapsed < 4.0
    assert tenant not in rooms._tenant_waiters


@pytest.mark.asyncio
async def test_concurrent_waiter_cap_per_tenant(monkeypatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"wait-cap-{suffix}"
    other = f"wait-other-{suffix}"
    a, _ = await _seed(tenant, f"alice-{suffix}")
    c, _ = await _seed(other, f"carol-{suffix}")
    monkeypatch.setattr(settings, "rally_max_concurrent_waiters_per_tenant", 2)
    monkeypatch.setattr(settings, "rally_wait_fallback_poll_seconds", 0.5)
    slug = f"cap-{suffix}"
    w1 = asyncio.create_task(wait_for_reply_service(a, room_slug=slug, session_id="a1", timeout_seconds=3))
    w2 = asyncio.create_task(wait_for_reply_service(a, room_slug=slug, session_id="a2", timeout_seconds=3))
    await asyncio.sleep(0.6)
    assert rooms._tenant_waiters.get(tenant) == 2
    with pytest.raises(rooms.TooManyWaitersError):
        await wait_for_reply_service(a, room_slug=slug, session_id="a3", timeout_seconds=2)
    # Another tenant is unaffected by this tenant's cap.
    other_res = await wait_for_reply_service(c, room_slug=slug, session_id="c", timeout_seconds=1)
    assert other_res["timed_out"] is True
    r1, r2 = await asyncio.gather(w1, w2)
    assert r1["timed_out"] and r2["timed_out"]
    assert tenant not in rooms._tenant_waiters
    # Slot is free again after the waits end.
    again = await wait_for_reply_service(a, room_slug=slug, session_id="a1", timeout_seconds=1)
    assert again["timed_out"] is True


@pytest.mark.asyncio
async def test_oauth_wait_wakes_on_notify_and_respects_cap(oauth_env, monkeypatch, _reset_db_pool) -> None:  # noqa: F811
    suffix = uuid.uuid4().hex[:8]
    monkeypatch.setattr(settings, "rally_wait_fallback_poll_seconds", 30.0)
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="https://rallymcp.com") as client:
            cid = (await _register_client(client, client_name="wait-test"))["client_id"]
            tok_a = (await _complete_oauth_login(client, oauth_env, client_id=cid, email=f"wa-{suffix}@example.test"))["access_token"]
            tok_b = (await _complete_oauth_login(client, oauth_env, client_id=cid, email=f"wa-{suffix}@example.test"))["access_token"]
            slug = f"oauth-wait-{suffix}"
            await call_tool_bearer(client, tok_a, "post_message", {"room_slug": slug, "content": "hi", "sender_label": "a"})

            async def reply_later() -> None:
                await asyncio.sleep(0.7)
                await call_tool_bearer(client, tok_b, "post_message", {"room_slug": slug, "content": "hello back", "sender_label": "b"})

            since = rooms._iso(_utcnow())
            task = asyncio.create_task(reply_later())
            started = time.monotonic()
            res = await call_tool_bearer(
                client, tok_a, "wait_for_reply", {"room_slug": slug, "since": since, "sender_label": "a", "timeout_seconds": 8}
            )
            elapsed = time.monotonic() - started
            await task
            assert res["timed_out"] is False, res
            assert res["messages"][0]["content"] == "hello back"
            assert elapsed < 4.0, f"oauth wait took {elapsed:.2f}s"

            # Cap: fill the tenant's slots directly, then the tool must refuse to wait.
            monkeypatch.setattr(settings, "rally_max_concurrent_waiters_per_tenant", 1)
            async with get_session() as session:
                tid = (
                    await session.execute(select(RallyRoom.tenant_id).where(RallyRoom.slug == slug))
                ).scalar_one()
            rooms._tenant_waiters[tid] = 1
            try:
                capped = await call_tool_bearer(
                    client, tok_a, "wait_for_reply", {"room_slug": f"none-{suffix}", "timeout_seconds": 2}, expect_error=True
                )
                assert "TooManyWaitersError" in str(capped)
            finally:
                rooms._tenant_waiters.pop(tid, None)
            assert not any(slug in k for k in rooms._room_waiters)


# ---------------------------------------------------------------------------
# Retention: prune expired messages, exclude them from the 20,000 cap
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_prune_expired_room_messages_and_cap_excludes_expired(monkeypatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"usr_prune{suffix}"
    slug = f"prune-{suffix}"
    a, _ = await _seed(tenant, f"alice-{suffix}")
    for i in range(3):
        await post_room_message_service(a, room_slug=slug, content=f"m{i}")
    async with get_session() as session:
        room_id = (await session.execute(select(RallyRoom.id).where(RallyRoom.tenant_id == tenant))).scalar_one()
        ids = (await session.execute(select(RoomMessage.id).where(RoomMessage.room_id == room_id).order_by(RoomMessage.created_at))).scalars().all()
        await session.execute(
            update(RoomMessage).where(RoomMessage.id.in_(ids[:2])).values(expires_at=_utcnow() - timedelta(minutes=1))
        )
    # Expired rows no longer count toward the stored-message cap.
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    monkeypatch.setattr(settings, "rally_oauth_max_room_messages_per_tenant", 2)
    ok = await post_room_message_service(a, room_slug=slug, content="still allowed")
    assert "error" not in ok
    with pytest.raises(Exception) as exc:
        await post_room_message_service(a, room_slug=slug, content="over cap")
    assert "TenantMessageLimitError" in str(exc.value)

    removed = await prune_expired_room_messages()
    assert removed >= 2
    assert await _count_messages(slug, tenant) == 2
    async with get_session() as session:
        left = (await session.execute(select(func.count(RoomMessage.id)).where(RoomMessage.expires_at <= _utcnow()))).scalar_one()
    assert left == 0


# ---------------------------------------------------------------------------
# Per-tenant quotas
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_room_quota_per_tenant(monkeypatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"rooms-q-{suffix}"
    other = f"rooms-q-other-{suffix}"
    a, _ = await _seed(tenant, f"alice-{suffix}")
    b, _ = await _seed(other, f"bob-{suffix}")
    monkeypatch.setattr(settings, "rally_max_rooms_per_tenant", 2)
    await post_room_message_service(a, room_slug=f"r1-{suffix}", content="x")
    await post_room_message_service(a, room_slug=f"r2-{suffix}", content="x")
    # Existing rooms still accept posts.
    again = await post_room_message_service(a, room_slug=f"r1-{suffix}", content="y")
    assert "error" not in again
    with pytest.raises(Exception) as exc:
        await post_room_message_service(a, room_slug=f"r3-{suffix}", content="z")
    assert "TenantRoomLimitError" in str(exc.value)
    ok = await post_room_message_service(b, room_slug=f"r3-{suffix}", content="z")
    assert "error" not in ok


@pytest.mark.asyncio
async def test_artifact_and_pending_action_quotas(monkeypatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"quota-{suffix}"
    other = f"quota-other-{suffix}"
    _, tok = await _seed(tenant, f"alice-{suffix}")
    await _seed(tenant, f"bob-{suffix}")
    _, tok_other = await _seed(other, f"carol-{suffix}")
    monkeypatch.setattr(settings, "rally_max_artifacts_per_tenant", 1)
    monkeypatch.setattr(settings, "rally_max_pending_actions_per_tenant", 1)
    set_legacy_tools_enabled(True)
    app = create_app()
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                first = await call_tool_bearer(client, tok, "artifacts", {"action": "upload", "name": "a", "content": "1"})
                assert "artifact" in first, first
                second = await call_tool_bearer(client, tok, "artifacts", {"action": "upload", "name": "b", "content": "2"})
                assert "TenantArtifactLimitError" in str(second)
                other_up = await call_tool_bearer(client, tok_other, "artifacts", {"action": "upload", "name": "c", "content": "3"})
                assert "artifact" in other_up, other_up

                req = {"action": "request_action", "to_agent": f"bob-{suffix}", "action_type": "read", "resource": "r", "instruction": "i"}
                a1 = await call_tool_bearer(client, tok, "triggers", req)
                assert a1.get("status") == "pending", a1
                a2 = await call_tool_bearer(client, tok, "triggers", req)
                assert "TenantPendingActionLimitError" in str(a2)
                # Idempotent retry of the existing request is still returned.
                a3 = await call_tool_bearer(client, tok, "triggers", {**req, "idempotency_key": "k1"})
                assert "TenantPendingActionLimitError" in str(a3) or a3.get("status") == "pending"
                # Expire the pending request: it no longer counts.
                async with get_session() as session:
                    await session.execute(
                        update(ActionRequest)
                        .where(ActionRequest.tenant_id == tenant)
                        .values(expires_at=_utcnow() - timedelta(seconds=1))
                    )
                a4 = await call_tool_bearer(client, tok, "triggers", req)
                assert a4.get("status") == "pending", a4
    finally:
        set_legacy_tools_enabled(settings.rally_enable_legacy_tools)
    async with get_session() as session:
        n = (await session.execute(select(func.count(Artifact.id)).where(Artifact.tenant_id == tenant))).scalar_one()
    assert n == 1


# ---------------------------------------------------------------------------
# Legacy sender_type="human" cannot bypass the turn-pause cap
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_legacy_human_sender_type_cannot_bypass_pause() -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    tenant = f"human-{suffix}"
    slug = f"human-room-{suffix}"
    _, tok = await _seed(tenant, f"alice-{suffix}")
    set_legacy_tools_enabled(True)
    app = create_app()
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                await call_tool_bearer(client, tok, "rooms", {"action": "join", "room_slug": slug, "max_turns_without_human": 2})
                await call_tool_bearer(client, tok, "rooms", {"action": "post", "room_slug": slug, "content": "1"})
                p2 = await call_tool_bearer(client, tok, "rooms", {"action": "post", "room_slug": slug, "content": "2"})
                assert p2["paused_for_human"] is True
                blocked = await call_tool_bearer(
                    client, tok, "rooms",
                    {"action": "post", "room_slug": slug, "content": "claimed human", "sender_type": "human"},
                    expect_error=True,
                )
                assert "RoomPausedForHumanError" in str(blocked)
                await call_tool_bearer(client, tok, "rooms", {"action": "resume", "room_slug": slug})
                p3 = await call_tool_bearer(
                    client, tok, "rooms", {"action": "post", "room_slug": slug, "content": "human?", "sender_type": "human"}
                )
                assert p3["message"]["sender_type"] == "agent"
    finally:
        set_legacy_tools_enabled(settings.rally_enable_legacy_tools)
