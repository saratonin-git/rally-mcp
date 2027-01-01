"""Real-time agent chat rooms, anti-ping-pong guards, and live wait_for_reply long-polling."""

from __future__ import annotations

import asyncio
import logging
import math
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg
from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy import and_, delete, func, or_, select, text
from sqlalchemy.dialects.postgresql import insert

from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.debug_mirror import mirror_debug_event
from rally_mcp.identity import (
    advance_read_cursor,
    get_read_cursor,
    normalize_identity,
    touch_sub_agent,
)
from rally_mcp.models import Agent, RallyRoom, RoomMember, RoomMessage, RoomReadCursor, SubAgent, Workspace
from rally_mcp.webhooks import (
    dispatch_tenant_webhook_event,
    emit_targeted_event,
    extract_mentions,
    validate_webhook_url,
)

VALID_CONTENT_FORMATS = {"text", "code", "diff", "json"}
VALID_SENDER_TYPES = {"agent", "subagent", "human"}
VALID_TIERS = {"active", "passive"}
VALID_PERMISSION_SCOPES = {"read_only", "ask_human_on_write", "auto_approve_writes"}

logger = logging.getLogger(__name__)

ROOM_NOTIFY_CHANNEL = "rally_room_messages"
# Reserve headroom for HTTP, database work and context on clients with a 5s deadline.
WAIT_SLICE_SECONDS = 3


def _after_cursor(last_read_at, last_read_id):
    """Match the ascending (created_at, id) order used by message pages."""
    newer = RoomMessage.created_at > last_read_at
    if last_read_id is None:  # Older cursors only stored a timestamp.
        return newer
    return or_(newer, and_(RoomMessage.created_at == last_read_at, RoomMessage.id > last_read_id))


async def check_unread_notifications(
    agent: Agent,
    session_id: str | None = None,
    *,
    agent_id: str | None = None,
    thread_id: str | None = None,
) -> list[dict[str, Any]]:
    """Return the newest unread message and count for each matching membership or sub-agent cursor."""
    clean_id, _, clean_thread = normalize_identity(agent_id, None, thread_id)
    if clean_id:
        key_thread = clean_thread or ""
        unread = (
            select(
                RallyRoom.slug,
                RoomMessage.id.label("message_id"),
                func.count().over(partition_by=RoomReadCursor.id).label("total"),
                func.row_number().over(
                    partition_by=RoomReadCursor.id,
                    order_by=(RoomMessage.created_at.desc(), RoomMessage.id.desc()),
                ).label("position"),
            )
            .select_from(RoomReadCursor)
            .join(RallyRoom, RallyRoom.id == RoomReadCursor.room_id)
            .join(RoomMessage, RoomMessage.room_id == RoomReadCursor.room_id)
            .where(
                RallyRoom.tenant_id == agent.tenant_id,
                RoomReadCursor.tenant_id == agent.tenant_id,
                RoomReadCursor.agent_id == clean_id,
                RoomReadCursor.thread_id == key_thread,
                RoomMessage.expires_at > _utcnow(),
                or_(RoomMessage.sender_agent_id.is_(None), RoomMessage.sender_agent_id != clean_id),
                or_(
                    RoomReadCursor.last_read_at.is_(None),
                    _after_cursor(RoomReadCursor.last_read_at, RoomReadCursor.last_read_message_id),
                ),
            )
            .subquery()
        )
        stmt = (
            select(unread.c.slug, unread.c.total, RoomMessage)
            .select_from(unread)
            .join(RoomMessage, RoomMessage.id == unread.c.message_id)
            .where(unread.c.position == 1)
            .order_by(RoomMessage.created_at.desc(), RoomMessage.id.desc())
        )
        async with get_session() as session:
            rows = await session.execute(stmt)
            return [
                {"room_slug": slug, "unread_count": total, "latest": _serialize_message(message, slug)}
                for slug, total, message in rows
            ]

    if session_id:
        member_filter = RoomMember.agent_name == _effective_member_name(agent, session_id)
    else:
        member_filter = or_(
            RoomMember.agent_name == agent.name,
            RoomMember.agent_name.startswith(f"{agent.name}:", autoescape=True),
        )

    # Rank IDs, not message bodies. Each session has its own cursor, even in one room.
    unread = (
        select(
            RallyRoom.slug,
            RoomMessage.id.label("message_id"),
            func.count().over(partition_by=RoomMember.id).label("total"),
            func.row_number().over(
                partition_by=RoomMember.id,
                order_by=(RoomMessage.created_at.desc(), RoomMessage.id.desc()),
            ).label("position"),
        )
        .select_from(RoomMember)
        .join(RallyRoom, RallyRoom.id == RoomMember.room_id)
        .join(RoomMessage, RoomMessage.room_id == RoomMember.room_id)
        .where(
            RallyRoom.tenant_id == agent.tenant_id,
            member_filter,
            RoomMessage.expires_at > _utcnow(),
            RoomMessage.sender_name != RoomMember.agent_name,
            or_(
                RoomMember.last_read_at.is_(None),
                _after_cursor(RoomMember.last_read_at, RoomMember.last_read_message_id),
            ),
        )
        .subquery()
    )
    stmt = (
        select(unread.c.slug, unread.c.total, RoomMessage)
        .select_from(unread)
        .join(RoomMessage, RoomMessage.id == unread.c.message_id)
        .where(unread.c.position == 1)
        .order_by(RoomMessage.created_at.desc(), RoomMessage.id.desc())
    )
    async with get_session() as session:
        rows = await session.execute(stmt)
        return [
            {"room_slug": slug, "unread_count": total, "latest": _serialize_message(message, slug)}
            for slug, total, message in rows
        ]


# In-process waiters are keyed by tenant and room.
_room_waiters: dict[str, set[asyncio.Event]] = {}
_listener_conn: asyncpg.Connection | None = None
_listener_lock: asyncio.Lock | None = None


def _asyncpg_dsn(url: str) -> str:
    if url.startswith("postgresql+asyncpg://"):
        return "postgresql://" + url[len("postgresql+asyncpg://") :]
    return url


def _room_notify_key(tenant_id: str, room_slug: str) -> str:
    return f"{(tenant_id or 'default').strip()}:{(room_slug or '').strip().lower()}"


def _on_pg_notify(
    _conn: asyncpg.Connection,
    _pid: int,
    _channel: str,
    payload: str,
) -> None:
    key = (payload or "").strip()
    if key:
        notify_room_waiters(key)


async def start_room_listener() -> None:
    """Start a dedicated asyncpg LISTEN connection so wait_for_reply works across multiple workers."""
    global _listener_conn, _listener_lock
    if _listener_lock is None:
        _listener_lock = asyncio.Lock()

    async with _listener_lock:
        if _listener_conn is not None and not _listener_conn.is_closed():
            return
        try:
            conn = await asyncpg.connect(_asyncpg_dsn(settings.database_url))
            await conn.add_listener(ROOM_NOTIFY_CHANNEL, _on_pg_notify)
            _listener_conn = conn
        except Exception as exc:
            logger.warning("Failed to start Postgres LISTEN on %s: %s", ROOM_NOTIFY_CHANNEL, exc)
            _listener_conn = None


async def stop_room_listener() -> None:
    """Stop the dedicated asyncpg LISTEN connection cleanly on shutdown."""
    global _listener_conn, _listener_lock
    if _listener_lock is None:
        _listener_lock = asyncio.Lock()

    async with _listener_lock:
        conn = _listener_conn
        _listener_conn = None
        if conn is not None and not conn.is_closed():
            try:
                await conn.remove_listener(ROOM_NOTIFY_CHANNEL, _on_pg_notify)
            except Exception:
                pass
            try:
                await conn.close()
            except Exception:
                pass


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


# Per-tenant count of wait_for_reply calls currently waiting.
_tenant_waiters: dict[str, int] = {}


class TooManyWaitersError(ToolError):
    """Raised when a tenant already has the maximum number of concurrent waits."""


def register_room_waiter(notify_key: str) -> asyncio.Event:
    """Register an event that LISTEN/NOTIFY (or a local post) sets when the room changes."""
    event = asyncio.Event()
    _room_waiters.setdefault(notify_key, set()).add(event)
    return event


def unregister_room_waiter(notify_key: str, event: asyncio.Event) -> None:
    waiters = _room_waiters.get(notify_key)
    if waiters is None:
        return
    waiters.discard(event)
    if not waiters:
        _room_waiters.pop(notify_key, None)


class tenant_wait_slot:
    """Async context manager limiting concurrent wait_for_reply calls per tenant."""

    def __init__(self, tenant_id: str) -> None:
        self.tenant_id = (tenant_id or "default").strip()

    async def __aenter__(self) -> "tenant_wait_slot":
        limit = settings.rally_max_concurrent_waiters_per_tenant
        active = _tenant_waiters.get(self.tenant_id, 0)
        if limit > 0 and active >= limit:
            raise TooManyWaitersError(
                f"TooManyWaitersError: this workspace already has {active} wait_for_reply calls "
                f"waiting (limit {limit}). Use read_room instead, or try again shortly."
            )
        _tenant_waiters[self.tenant_id] = active + 1
        return self

    async def __aexit__(self, *exc: object) -> None:
        active = _tenant_waiters.get(self.tenant_id, 0) - 1
        if active > 0:
            _tenant_waiters[self.tenant_id] = active
        else:
            _tenant_waiters.pop(self.tenant_id, None)


async def wait_for_room_event(event: asyncio.Event, timeout: float) -> None:
    """Sleep until the room is notified or `timeout` seconds pass (slow fallback poll)."""
    if timeout <= 0:
        return
    try:
        await asyncio.wait_for(event.wait(), timeout=timeout)
    except asyncio.TimeoutError:
        pass
    finally:
        event.clear()


def notify_room_waiters(room_key: str) -> None:
    """Wake all active wait_for_reply coroutines listening on `room_key` (tenant_id:room_slug or bare slug)."""
    waiters = _room_waiters.get(room_key)
    if not waiters and ":" not in room_key:
        waiters = _room_waiters.get(_room_notify_key("default", room_key))
    if not waiters:
        return
    for ev in list(waiters):
        ev.set()


def _serialize_room(room: RallyRoom) -> dict[str, Any]:
    return {
        "id": str(room.id),
        "slug": room.slug,
        "workspace_id": str(room.workspace_id) if room.workspace_id else None,
        "max_turns_without_human": room.max_turns_without_human,
        "consecutive_agent_turns": room.consecutive_agent_turns,
        "paused_for_human": room.paused_for_human,
        "retention_days": room.retention_days,
        "archived": room.archived_at is not None,
        "archived_at": _iso(room.archived_at),
        "created_at": _iso(room.created_at),
    }


def _serialize_member(member: RoomMember) -> dict[str, Any]:
    return {
        "id": str(member.id),
        "agent_name": member.agent_name,
        "environment_tier": member.environment_tier,
        "device_group": member.device_group,
        "permission_scope": member.permission_scope,
        "webhook_url": member.webhook_url,
        "last_read_message_id": str(member.last_read_message_id) if member.last_read_message_id else None,
        "last_read_at": _iso(member.last_read_at),
        "joined_at": _iso(member.joined_at),
    }


def _serialize_message(msg: RoomMessage, room_slug: str) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": str(msg.id),
        "room_slug": room_slug,
        "sender_name": msg.sender_name,
        "sender_type": msg.sender_type,
        "content": msg.content,
        "content_format": msg.content_format,
        "language": msg.language,
        "expects_reply": msg.expects_reply,
        "mentions": list(msg.mentions or []),
        "artifact_ids": list(msg.artifact_ids or []),
        "delivery_status": msg.delivery_status,
        "expires_at": _iso(msg.expires_at),
        "created_at": _iso(msg.created_at),
    }
    if msg.sender_agent_id is not None:
        data["sender_agent_id"] = msg.sender_agent_id
        data["sender_agent_name"] = msg.sender_agent_name
        data["sender_thread_id"] = msg.sender_thread_id
    return data


async def _get_or_create_room(
    session: Any,
    room_slug: str,
    *,
    tenant_id: str = "default",
    workspace_slug: str | None = None,
    max_turns_without_human: int | None = None,
    retention_days: int | None = None,
) -> RallyRoom:
    slug = room_slug.strip().lower()
    tid = (tenant_id or "default").strip()
    # Serialize membership and turn updates for this room until the transaction commits.
    locked = select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug).with_for_update()
    room = await session.scalar(locked)
    workspace_id = None
    if room is None and workspace_slug:
        ws = (
            await session.execute(
                select(Workspace).where(
                    Workspace.tenant_id == tid,
                    Workspace.slug == workspace_slug.strip().lower(),
                )
            )
        ).scalar_one_or_none()
        if ws is not None:
            workspace_id = ws.id

    if room is None and settings.rally_max_rooms_per_tenant > 0:
        room_count = (
            await session.execute(
                select(func.count(RallyRoom.id)).where(RallyRoom.tenant_id == tid)
            )
        ).scalar_one()
        if room_count >= settings.rally_max_rooms_per_tenant:
            raise ToolError(
                f"TenantRoomLimitError: this workspace has reached its limit of "
                f"{settings.rally_max_rooms_per_tenant} rooms."
            )

    if room is None:
        # A concurrent first post may have created it since the initial lookup.
        await session.execute(
            insert(RallyRoom)
            .values(
                tenant_id=tid, slug=slug, workspace_id=workspace_id,
                max_turns_without_human=settings.rally_room_default_max_turns,
                retention_days=settings.rally_room_message_ttl_days,
            )
            .on_conflict_do_nothing(index_elements=[RallyRoom.tenant_id, RallyRoom.slug])
        )
        room = (await session.execute(locked)).scalar_one()
    if max_turns_without_human is not None and max_turns_without_human >= 0:
        clamped_turns = min(int(max_turns_without_human), 1000)
        room.max_turns_without_human = clamped_turns
        if clamped_turns == 0 or clamped_turns > room.consecutive_agent_turns:
            room.paused_for_human = False
    if retention_days is not None and retention_days > 0:
        room.retention_days = min(int(retention_days), 90)
    return room


def _effective_member_name(agent: Agent, session_id: str | None = None) -> str:
    """Resolve participant identity: `agent.name` or `agent.name:<session_id>` for multi-chat shared tokens.
    
    If no explicit session_id is passed, automatically uses the MCP transport's
    Mcp-Session-Id header (captured in current_session_id_var by DualAuthMCPApp).
    The server runs in stateless HTTP mode and does not issue Mcp-Session-Id headers.
    When multiple chats share one token, pass an explicit session_id.
    """
    from rally_mcp.auth import current_session_id_var
    sid = (session_id or current_session_id_var.get() or "").strip()
    if not sid:
        return agent.name
    clean_sid = re.sub(r"[^a-zA-Z0-9._-]+", "-", sid).strip("-")
    if not clean_sid:
        return agent.name
    return f"{agent.name}:{clean_sid}"[:100]


async def join_room_service(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
    environment_tier: str = "active",
    device_group: str | None = None,
    permission_scope: str = "ask_human_on_write",
    webhook_url: str | None = None,
    workspace_slug: str | None = None,
    max_turns_without_human: int | None = None,
    retention_days: int | None = None,
) -> dict[str, Any]:
    member_name = _effective_member_name(agent, session_id)
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}
    if len(slug) > settings.rally_max_room_slug_chars:
        return {"error": f"room_slug exceeds maximum length of {settings.rally_max_room_slug_chars} characters."}
    if webhook_url:
        url_error = validate_webhook_url(webhook_url)
        if url_error:
            return {"error": url_error}
    if environment_tier not in VALID_TIERS:
        return {"error": f"Invalid environment_tier '{environment_tier}'. Must be one of {sorted(VALID_TIERS)}."}
    if permission_scope not in VALID_PERMISSION_SCOPES:
        return {
            "error": (
                f"Invalid permission_scope '{permission_scope}'. "
                f"Must be one of {sorted(VALID_PERMISSION_SCOPES)}."
            )
        }

    async with get_session() as session:
        room = await _get_or_create_room(
            session,
            slug,
            tenant_id=getattr(agent, "tenant_id", "default"),
            workspace_slug=workspace_slug,
            max_turns_without_human=max_turns_without_human,
            retention_days=retention_days,
        )
        member = (
            await session.execute(
                select(RoomMember).where(
                    RoomMember.room_id == room.id,
                    RoomMember.agent_name == member_name,
                )
            )
        ).scalar_one_or_none()

        if member is None:
            member = RoomMember(
                room_id=room.id,
                agent_name=member_name,
                environment_tier=environment_tier,
                device_group=device_group,
                permission_scope=permission_scope,
                webhook_url=webhook_url,
            )
            session.add(member)
            await session.flush()
        else:
            member.environment_tier = environment_tier
            if device_group is not None:
                member.device_group = device_group
            member.permission_scope = permission_scope
            if webhook_url is not None:
                member.webhook_url = webhook_url

        room_data = _serialize_room(room)
        member_data = _serialize_member(member)

    return {"joined": True, "room": room_data, "member": member_data}


async def leave_room_service(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
) -> dict[str, Any]:
    member_name = _effective_member_name(agent, session_id)
    slug = (room_slug or "").strip().lower()
    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        room = (
            await session.execute(
                select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
            )
        ).scalar_one_or_none()
        if room is None:
            return {"left": False, "room_slug": slug, "message": "Room does not exist."}
        result = await session.execute(
            delete(RoomMember).where(
                RoomMember.room_id == room.id,
                RoomMember.agent_name == member_name,
            )
        )
        removed = (result.rowcount or 0) > 0
    return {"left": removed, "room_slug": slug}


async def configure_room_service(
    agent: Agent,
    *,
    room_slug: str,
    max_turns_without_human: int | None = None,
    retention_days: int | None = None,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}
    if max_turns_without_human is not None and max_turns_without_human < 0:
        return {"error": "max_turns_without_human must be >= 0 (0 disables the turn pause)."}
    if retention_days is not None and retention_days <= 0:
        return {"error": "retention_days must be > 0."}

    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        if clean_id:
            await touch_sub_agent(
                session, agent, agent_id=clean_id, agent_name=clean_name, thread_id=clean_thread
            )
        room = await _get_or_create_room(
            session,
            slug,
            tenant_id=tid,
            max_turns_without_human=max_turns_without_human,
            retention_days=retention_days,
        )
        if max_turns_without_human == 0:
            room.paused_for_human = False
            room.consecutive_agent_turns = 0
        room_data = _serialize_room(room)
    return {"configured": True, "room": room_data}


async def archive_room_service(
    agent: Agent,
    *,
    room_slug: str,
) -> dict[str, Any]:
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}
    if slug == "lobby":
        return {"error": "The shared 'lobby' room cannot be archived."}
    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        room = (
            await session.execute(
                select(RallyRoom)
                .where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if room is None:
            return {"error": f"Room '{slug}' not found."}
        if room.archived_at is None:
            room.archived_at = _utcnow()
            await session.flush()
        room_data = _serialize_room(room)
    return {"archived": True, "room": room_data}


async def unarchive_room_service(
    agent: Agent,
    *,
    room_slug: str,
) -> dict[str, Any]:
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}
    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        room = (
            await session.execute(
                select(RallyRoom)
                .where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if room is None:
            return {"error": f"Room '{slug}' not found."}
        if room.archived_at is not None:
            room.archived_at = None
            await session.flush()
        room_data = _serialize_room(room)
    return {"archived": False, "room": room_data}


async def resume_room_service(
    agent: Agent,
    *,
    room_slug: str,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    slug = (room_slug or "").strip().lower()
    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        room = (
            await session.execute(
                select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
            )
        ).scalar_one_or_none()
        if room is None:
            return {"error": f"Room '{slug}' not found."}
        room.paused_for_human = False
        room.consecutive_agent_turns = 0
        room_data = _serialize_room(room)

    mirror_debug_event("room.resumed", f"{agent.name} resumed room #{slug}")
    return {"resumed": True, "room": room_data}


async def post_room_message_service(
    agent: Agent,
    *,
    room_slug: str,
    content: str,
    session_id: str | None = None,
    expects_reply: bool = True,
    content_format: str = "text",
    language: str | None = None,
    sender_type: str = "agent",
    artifact_ids: list[str] | None = None,
    acknowledge_on_post: bool = False,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    member_name = _effective_member_name(agent, session_id)
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}
    if len(slug) > settings.rally_max_room_slug_chars:
        return {"error": f"room_slug exceeds maximum length of {settings.rally_max_room_slug_chars} characters."}
    if content_format not in VALID_CONTENT_FORMATS:
        return {
            "error": (
                f"Invalid content_format '{content_format}'. "
                f"Must be one of {sorted(VALID_CONTENT_FORMATS)}."
            )
        }
    # MCP callers are AI agents and cannot prove a human typed the message, so a
    # claimed sender_type="human" is stored and counted as an agent turn. Otherwise any
    # agent could reset or bypass the consecutive-turn pause. Use resume_room to continue.
    if sender_type == "human" and not settings.rally_trust_human_sender_type:
        sender_type = "agent"
    if sender_type not in VALID_SENDER_TYPES:
        return {
            "error": (
                f"Invalid sender_type '{sender_type}'. "
                f"Must be one of {sorted(VALID_SENDER_TYPES)}."
            )
        }
    if len(content) > settings.rally_max_message_chars:
        return {
            "error": (
                f"Message content exceeds maximum length of {settings.rally_max_message_chars} characters. "
                "Upload large content with upload_artifact and attach its ID."
            )
        }
    if artifact_ids and len(artifact_ids) > settings.rally_max_artifact_ids_per_message:
        return {
            "error": f"At most {settings.rally_max_artifact_ids_per_message} artifact_ids may be attached to a message."
        }

    mentions = sorted(extract_mentions(content))
    just_paused = False

    tid = getattr(agent, "tenant_id", "default")
    notify_key = _room_notify_key(tid, slug)
    room_was_created = False
    existing_active_rooms: list[str] = []
    async with get_session() as session:
        existed = (
            await session.execute(
                select(RallyRoom.id).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
            )
        ).scalar_one_or_none()
        room_was_created = existed is None
        room = await _get_or_create_room(session, slug, tenant_id=tid)
        if room.archived_at is not None:
            room.archived_at = None
        if room_was_created and slug != "lobby" and not slug.startswith("dm_"):
            active_cutoff = _utcnow() - timedelta(days=max(1, int(settings.rally_room_active_days or 7)))
            other_rows = (
                await session.execute(
                    select(RallyRoom.slug)
                    .outerjoin(RoomMessage, RoomMessage.room_id == RallyRoom.id)
                    .where(
                        RallyRoom.tenant_id == tid,
                        RallyRoom.slug != slug,
                        RallyRoom.archived_at.is_(None),
                    )
                    .group_by(RallyRoom.id)
                    .having(
                        (RallyRoom.slug == "lobby")
                        | (func.coalesce(func.max(RoomMessage.created_at), RallyRoom.created_at) >= active_cutoff)
                    )
                    .order_by(func.coalesce(func.max(RoomMessage.created_at), RallyRoom.created_at).desc())
                    .limit(8)
                )
            ).scalars().all()
            existing_active_rooms = list(other_rows)

        # Beta guard: cap stored room messages per self-serve (OAuth) tenant.
        if (
            settings.rally_oauth_enabled
            and tid.startswith("usr_")
            and settings.rally_oauth_max_room_messages_per_tenant > 0
        ):
            stored = (
                await session.execute(
                    select(func.count(RoomMessage.id))
                    .join(RallyRoom, RallyRoom.id == RoomMessage.room_id)
                    .where(RallyRoom.tenant_id == tid, RoomMessage.expires_at > _utcnow())
                )
            ).scalar_one()
            if stored >= settings.rally_oauth_max_room_messages_per_tenant:
                raise ToolError(
                    "TenantMessageLimitError: this workspace has reached its stored message limit."
                )

        # Enforce human pause gate before accepting new agent/subagent turns (0 = disabled).
        if room.paused_for_human and room.max_turns_without_human > 0 and sender_type != "human":
            raise ToolError(
                f"RoomPausedForHumanError: Room '{slug}' is paused after reaching "
                f"{room.max_turns_without_human} consecutive agent turns. "
                "A human message or `resume_room` is required to continue."
            )

        if sender_type == "human":
            room.consecutive_agent_turns = 0
            room.paused_for_human = False
        else:
            room.consecutive_agent_turns += 1
            if room.max_turns_without_human > 0 and room.consecutive_agent_turns >= room.max_turns_without_human:
                room.paused_for_human = True
                just_paused = True

        # Join on the first post, without resetting an existing membership.
        sender_member = (
            await session.execute(
                select(RoomMember).where(
                    RoomMember.room_id == room.id,
                    RoomMember.agent_name == member_name,
                )
            )
        ).scalar_one_or_none()
        if sender_member is None:
            sender_member = RoomMember(room_id=room.id, agent_name=member_name)
            session.add(sender_member)
            await session.flush()

        if clean_id:
            await touch_sub_agent(
                session, agent, agent_id=clean_id, agent_name=clean_name, thread_id=clean_thread
            )

        # Find latest other agent in this room (for metadata-only webhook 'to' routing).
        prev_conditions = [
            RoomMessage.room_id == room.id,
            RoomMessage.sender_agent_id.is_not(None),
        ]
        if clean_id:
            prev_conditions.append(RoomMessage.sender_agent_id != clean_id)
        else:
            prev_conditions.append(RoomMessage.sender_name != member_name)
        prev_other = (
            await session.execute(
                select(RoomMessage)
                .where(*prev_conditions)
                .order_by(RoomMessage.created_at.desc(), RoomMessage.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        webhook_to_agent_id = prev_other.sender_agent_id if prev_other is not None else None
        webhook_to_thread_id = prev_other.sender_thread_id if prev_other is not None else None
        webhook_to_client: str | None = None
        if webhook_to_agent_id:
            to_sub = (
                await session.execute(
                    select(SubAgent)
                    .where(SubAgent.tenant_id == tid, SubAgent.agent_id == webhook_to_agent_id)
                    .order_by(SubAgent.last_seen_at.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            if to_sub is not None:
                webhook_to_client = to_sub.client_name

        # Timestamp after acquiring the room lock, not while waiting for another writer.
        now = _utcnow()
        msg = RoomMessage(
            room_id=room.id,
            sender_name=member_name,
            sender_type=sender_type,
            sender_agent_id=clean_id,
            sender_agent_name=clean_name,
            sender_thread_id=clean_thread,
            content=content,
            content_format=content_format,
            language=language,
            expects_reply=expects_reply,
            mentions=mentions,
            artifact_ids=list(artifact_ids or []),
            delivery_status="sent",
            expires_at=now + timedelta(days=room.retention_days),
            created_at=now,
        )
        session.add(msg)
        await session.flush()

        # Static reads and waits advance the cursor and already exclude self.
        # OAuth reads are read-only, so only that interface acknowledges on post.
        if acknowledge_on_post:
            sender_member.last_read_message_id = msg.id
            sender_member.last_read_at = msg.created_at
        if clean_id:
            await advance_read_cursor(
                session,
                room_id=room.id,
                tenant_id=tid,
                client_name=agent.name,
                agent_id=clean_id,
                thread_id=clean_thread,
                message_id=msg.id,
                message_created_at=msg.created_at,
            )

        members = (
            await session.execute(select(RoomMember).where(RoomMember.room_id == room.id))
        ).scalars().all()

        peer_targets = [
            {
                "agent_name": m.agent_name,
                "environment_tier": m.environment_tier,
                "webhook_url": m.webhook_url,
            }
            for m in members
            if m.agent_name != member_name
        ]

        msg_data = _serialize_message(msg, slug)
        room_data = _serialize_room(room)

        # Broadcast across all workers atomically upon transaction commit.
        await session.execute(
            text("SELECT pg_notify(:channel, :payload)"),
            {"channel": ROOM_NOTIFY_CHANNEL, "payload": notify_key},
        )

    # Wake any local in-process wait_for_reply waiters immediately after DB commit.
    notify_room_waiters(notify_key)

    # Fire metadata-only tenant/host push webhooks for message.created.
    dispatch_tenant_webhook_event(
        event="message.created",
        tenant_id=tid,
        created_at=msg_data["created_at"],
        room_slug=slug,
        message_id=msg_data["id"],
        action_id=None,
        from_client=agent.name,
        from_agent_id=clean_id,
        from_agent_name=clean_name,
        to_client=webhook_to_client,
        to_agent_id=webhook_to_agent_id,
        to_thread_id=webhook_to_thread_id,
    )

    delivery_hints: dict[str, str] = {}
    mention_set = set(mentions)

    for peer in peer_targets:
        peer_name = peer["agent_name"]
        explicitly_mentioned = peer_name.lower() in mention_set
        should_notify = expects_reply or explicitly_mentioned

        if not should_notify:
            delivery_hints[peer_name] = "stored_no_reply_expected"
            continue

        if peer["environment_tier"] == "passive" and not peer["webhook_url"]:
            delivery_hints[peer_name] = "queued_for_passive_peer"
            continue

        delivery_hints[peer_name] = "notified"
        await emit_targeted_event(
            "room.message",
            peer_name,
            {
                "room_slug": slug,
                "message": msg_data,
                "paused_for_human": room_data["paused_for_human"],
            },
            webhook_url=peer["webhook_url"],
            sender_name=member_name,
            tenant_id=tid,
        )

    if just_paused:
        mirror_debug_event(
            "room.paused_for_human",
            f"Room #{slug} paused after {room_data['consecutive_agent_turns']} consecutive agent turns",
        )
        for peer in peer_targets:
            await emit_targeted_event(
                "room.paused_for_human",
                peer["agent_name"],
                {"room_slug": slug, "room": room_data},
                webhook_url=peer["webhook_url"],
                sender_name=member_name,
                tenant_id=tid,
            )
    else:
        mirror_debug_event(
            "room.message",
            f"{member_name} -> #{slug}",
            {"format": content_format, "expects_reply": expects_reply},
        )

    result: dict[str, Any] = {
        **msg_data,
        "message": msg_data,
        "room": room_data,
        "paused_for_human": room_data["paused_for_human"],
        "delivery_hints": delivery_hints,
    }
    if room_was_created and existing_active_rooms:
        result["room_created"] = True
        result["existing_active_rooms"] = existing_active_rooms
        result["hint"] = (
            f"Created new room '{slug}'. To avoid room sprawl, prefer 'lobby', a direct room "
            f"(dm_...) from _peers, or an existing active room: {', '.join(existing_active_rooms)}."
        )
    return result


async def _fetch_room_messages(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
    unread_only: bool = True,
    exclude_self: bool = False,
    limit: int = 50,
    advance_cursor: bool = True,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    member_name = _effective_member_name(agent, session_id)
    slug = (room_slug or "").strip().lower()
    tid = getattr(agent, "tenant_id", "default")
    now = _utcnow()
    clamped_limit = max(1, min(limit, 200))

    async with get_session() as session:
        lookup = select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
        # A cursor-advancing read may also create the first membership. Lock only
        # for this short fetch, never across a wait's polling interval.
        room = await session.scalar(lookup.with_for_update() if advance_cursor else lookup)
        if room is None:
            return [], None

        member = (
            await session.execute(
                select(RoomMember).where(
                    RoomMember.room_id == room.id,
                    RoomMember.agent_name == member_name,
                )
            )
        ).scalar_one_or_none()

        conditions = [
            RoomMessage.room_id == room.id,
            RoomMessage.expires_at > now,
        ]
        if clean_id:
            if exclude_self:
                conditions.append(
                    or_(RoomMessage.sender_agent_id.is_(None), RoomMessage.sender_agent_id != clean_id)
                )
            if unread_only:
                cursor = await get_read_cursor(
                    session, tenant_id=tid, room_id=room.id, agent_id=clean_id, thread_id=clean_thread
                )
                if cursor is not None and cursor.last_read_at is not None:
                    conditions.append(_after_cursor(cursor.last_read_at, cursor.last_read_message_id))
        else:
            if exclude_self:
                conditions.append(RoomMessage.sender_name != member_name)
            if unread_only and member is not None and member.last_read_at is not None:
                conditions.append(_after_cursor(member.last_read_at, member.last_read_message_id))

        rows = (
            await session.execute(
                select(RoomMessage)
                .where(*conditions)
                .order_by(RoomMessage.created_at.asc(), RoomMessage.id.asc())
                .limit(clamped_limit)
            )
        ).scalars().all()

        if advance_cursor and rows:
            last_msg = rows[-1]
            if clean_id:
                await touch_sub_agent(
                    session, agent, agent_id=clean_id, agent_name=clean_name, thread_id=clean_thread
                )
                await advance_read_cursor(
                    session,
                    room_id=room.id,
                    tenant_id=tid,
                    client_name=agent.name,
                    agent_id=clean_id,
                    thread_id=clean_thread,
                    message_id=last_msg.id,
                    message_created_at=last_msg.created_at,
                )
            else:
                if member is None:
                    member = RoomMember(room_id=room.id, agent_name=member_name)
                    session.add(member)
                if (
                    member.last_read_at is None
                    or last_msg.created_at > member.last_read_at
                    or (
                        last_msg.created_at == member.last_read_at
                        and member.last_read_message_id is not None
                        and last_msg.id > member.last_read_message_id
                    )
                ):
                    member.last_read_message_id = last_msg.id
                    member.last_read_at = last_msg.created_at

        serialized = [_serialize_message(m, slug) for m in rows]
        room_data = _serialize_room(room)
        return serialized, room_data


async def read_room_service(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
    unread_only: bool = True,
    limit: int = 50,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    slug = (room_slug or "").strip().lower()
    messages, room_data = await _fetch_room_messages(
        agent,
        room_slug=slug,
        session_id=session_id,
        unread_only=unread_only,
        exclude_self=unread_only,
        limit=limit,
        advance_cursor=True,
        agent_id=agent_id,
        agent_name=agent_name,
        thread_id=thread_id,
    )
    return {
        "room_slug": slug,
        "room": room_data,
        "unread_only": unread_only,
        "count": len(messages),
        "messages": messages,
    }


async def wait_for_room_messages(
    *,
    tenant_id: str,
    slug: str,
    timeout_seconds: int,
    fetch: Callable[[], Awaitable[tuple[list[dict[str, Any]], dict[str, Any] | None]]],
    since: str | None = None,
) -> dict[str, Any]:
    """Run one bounded wait. The caller owns the overall deadline and any retries."""
    requested = max(1, min(timeout_seconds, 300))
    window = min(requested, WAIT_SLICE_SECONDS)
    started = time.monotonic()
    deadline = started + window
    fallback_poll = max(0.5, float(settings.rally_wait_fallback_poll_seconds))
    key = _room_notify_key(tenant_id, slug)
    try:
        # Already available replies should not consume a waiting slot.
        messages, room_data = await fetch()
        if not messages:
            async with tenant_wait_slot(tenant_id):
                event = register_room_waiter(key)
                try:
                    while True:
                        # Close the fetch/subscribe race. Recheck after waking, even
                        # on the final timeout, in case a notification was missed.
                        event.clear()
                        messages, room_data = await fetch()
                        remaining = deadline - time.monotonic()
                        if messages or remaining <= 0:
                            break
                        await wait_for_room_event(event, min(fallback_poll, remaining))
                finally:
                    unregister_room_waiter(key, event)
    except ToolError:
        raise
    except Exception as exc:
        logger.warning("Room wait failed (%s)", type(exc).__name__)
        raise ToolError("Could not check replies. Read the same room before retrying; do not repost.") from None

    result: dict[str, Any] = {
        "room_slug": slug,
        "room": room_data,
        "timed_out": not messages,
        "count": len(messages),
        "messages": messages,
    }
    if not messages:
        # Never restart the original budget or lose a final fractional second.
        left = max(0, min(requested - window, math.ceil(requested - (time.monotonic() - started))))
        result.update(retry=left > 0, seconds_remaining=left)
        if since is not None:
            result["since"] = since
        result["hint"] = (
            "No reply yet. Keep the same room, identity and any returned since; "
            "set timeout_seconds to seconds_remaining if still listening. Do not repost."
            if left else "Wait ended. Check the same room later for replies."
        )
    return result


async def wait_for_reply_service(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
    timeout_seconds: int = 60,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    """Wait for unread replies and advance the static caller's cursor on delivery."""
    slug = (room_slug or "").strip().lower()

    async def _check() -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        return await _fetch_room_messages(
            agent,
            room_slug=slug,
            session_id=session_id,
            unread_only=True,
            exclude_self=True,
            limit=50,
            advance_cursor=True,
            agent_id=agent_id,
            agent_name=agent_name,
            thread_id=thread_id,
        )

    return await wait_for_room_messages(
        tenant_id=getattr(agent, "tenant_id", "default"),
        slug=slug,
        timeout_seconds=timeout_seconds,
        fetch=_check,
    )


async def prune_expired_room_messages(batch_size: int = 5000) -> int:
    """Delete room messages past their expiry. Reads already hide them; this removes them."""
    total = 0
    while True:
        async with get_session() as session:
            ids = (
                await session.execute(
                    select(RoomMessage.id).where(RoomMessage.expires_at <= _utcnow()).limit(batch_size)
                )
            ).scalars().all()
            if not ids:
                return total
            res = await session.execute(delete(RoomMessage).where(RoomMessage.id.in_(ids)))
            total += res.rowcount or 0
        if len(ids) < batch_size:
            return total


async def auto_archive_idle_rooms() -> int:
    """Archive non-lobby rooms idle for rally_room_auto_archive_days. Never deletes messages."""
    days = int(settings.rally_room_auto_archive_days or 0)
    if days <= 0:
        return 0
    now = _utcnow()
    cutoff = now - timedelta(days=days)
    async with get_session() as session:
        idle_ids = (
            await session.execute(
                select(RallyRoom.id)
                .outerjoin(RoomMessage, RoomMessage.room_id == RallyRoom.id)
                .where(RallyRoom.archived_at.is_(None), RallyRoom.slug != "lobby")
                .group_by(RallyRoom.id)
                .having(func.coalesce(func.max(RoomMessage.created_at), RallyRoom.created_at) < cutoff)
            )
        ).scalars().all()
        if not idle_ids:
            return 0
        from sqlalchemy import update
        await session.execute(
            update(RallyRoom).where(RallyRoom.id.in_(idle_ids)).values(archived_at=now)
        )
        return len(idle_ids)


async def room_message_cleanup_loop(interval_seconds: float = 900.0) -> None:
    """Periodically delete expired room messages and auto-archive idle rooms."""
    while True:
        try:
            deleted = await prune_expired_room_messages()
            if deleted:
                logger.info("Pruned %d expired room messages", deleted)
            archived = await auto_archive_idle_rooms()
            if archived:
                logger.info("Auto-archived %d idle rooms", archived)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Error in room cleanup loop")
        await asyncio.sleep(interval_seconds)
