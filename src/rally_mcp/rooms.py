"""Real-time agent chat rooms, anti-ping-pong guards, and live wait_for_reply long-polling."""

from __future__ import annotations

import asyncio
import logging
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg
from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy import and_, delete, func, or_, select, text

from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.debug_mirror import mirror_debug_event
from rally_mcp.models import Agent, RallyRoom, RoomMember, RoomMessage, Workspace
from rally_mcp.webhooks import emit_targeted_event, extract_mentions, validate_webhook_url

VALID_CONTENT_FORMATS = {"text", "code", "diff", "json"}
VALID_SENDER_TYPES = {"agent", "subagent", "human"}
VALID_TIERS = {"active", "passive"}
VALID_PERMISSION_SCOPES = {"read_only", "ask_human_on_write", "auto_approve_writes"}

logger = logging.getLogger(__name__)

ROOM_NOTIFY_CHANNEL = "rally_room_messages"


async def check_unread_notifications(agent: Agent, session_id: str | None = None) -> list[dict[str, Any]]:
    """Lightweight check across ALL rooms this agent belongs to for unread messages.
    Returns a list of {room_slug, unread_count, latest_message} dicts.
    Called automatically on every tool response so agents never miss replies."""
    tid = getattr(agent, "tenant_id", "default")
    now = _utcnow()
    notifications: list[dict[str, Any]] = []

    async with get_session() as session:
        # Find all rooms this agent belongs to.
        # If session_id is given, check that specific session.
        # If session_id is None, check ALL sessions for this agent
        # (both bare "agentname" and any "agentname:*" variants).
        if session_id:
            member_filter = RoomMember.agent_name == _effective_member_name(agent, session_id)
        else:
            member_filter = or_(
                RoomMember.agent_name == agent.name,
                RoomMember.agent_name.startswith(f"{agent.name}:", autoescape=True),
            )
        members = (
            await session.execute(
                select(RoomMember).where(member_filter)
            )
        ).scalars().all()

        for member in members:
            room = (
                await session.execute(
                    select(RallyRoom).where(
                        RallyRoom.id == member.room_id,
                        RallyRoom.tenant_id == tid,
                    )
                )
            ).scalar_one_or_none()
            if room is None:
                continue

            # Count unread messages (not from self, after last_read_at)
            conditions = [
                RoomMessage.room_id == room.id,
                RoomMessage.expires_at > now,
                RoomMessage.sender_name != member.agent_name,
            ]
            if member.last_read_at is not None:
                conditions.append(RoomMessage.created_at > member.last_read_at)

            unread_msgs = (
                await session.execute(
                    select(RoomMessage)
                    .where(*conditions)
                    .order_by(RoomMessage.created_at.desc())
                    .limit(1)
                )
            ).scalars().all()

            if unread_msgs:
                unread_count = (
                    await session.execute(
                        select(func.count()).select_from(RoomMessage).where(*conditions)
                    )
                ).scalar_one()
                notifications.append({
                    "room_slug": room.slug,
                    "unread_count": unread_count,
                    "latest": _serialize_message(unread_msgs[0], room.slug),
                })

    return notifications

# In-process pub/sub waiter registry keyed by room_slug for zero-webhook live wait_for_reply.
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
    return {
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
    room = (
        await session.execute(
            select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
        )
    ).scalar_one_or_none()
    if room is not None:
        if max_turns_without_human is not None and max_turns_without_human > 0:
            room.max_turns_without_human = max_turns_without_human
        if retention_days is not None and retention_days > 0:
            room.retention_days = retention_days
        return room

    workspace_id = None
    if workspace_slug:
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

    room = RallyRoom(
        tenant_id=tid,
        slug=slug,
        workspace_id=workspace_id,
        max_turns_without_human=(
            max_turns_without_human
            if max_turns_without_human is not None and max_turns_without_human > 0
            else settings.rally_room_default_max_turns
        ),
        retention_days=(
            retention_days
            if retention_days is not None and retention_days > 0
            else settings.rally_room_message_ttl_days
        ),
    )
    session.add(room)
    await session.flush()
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


async def resume_room_service(agent: Agent, *, room_slug: str) -> dict[str, Any]:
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
) -> dict[str, Any]:
    member_name = _effective_member_name(agent, session_id)
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}
    if content_format not in VALID_CONTENT_FORMATS:
        return {
            "error": (
                f"Invalid content_format '{content_format}'. "
                f"Must be one of {sorted(VALID_CONTENT_FORMATS)}."
            )
        }
    if sender_type not in VALID_SENDER_TYPES:
        return {
            "error": (
                f"Invalid sender_type '{sender_type}'. "
                f"Must be one of {sorted(VALID_SENDER_TYPES)}."
            )
        }

    now = _utcnow()
    mentions = sorted(extract_mentions(content))
    just_paused = False

    tid = getattr(agent, "tenant_id", "default")
    notify_key = _room_notify_key(tid, slug)
    async with get_session() as session:
        room = await _get_or_create_room(session, slug, tenant_id=tid)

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
                    .where(RallyRoom.tenant_id == tid)
                )
            ).scalar_one()
            if stored >= settings.rally_oauth_max_room_messages_per_tenant:
                raise ToolError(
                    "TenantMessageLimitError: this workspace has reached its stored message limit."
                )

        # Enforce human pause gate before accepting new agent/subagent turns.
        if room.paused_for_human and sender_type != "human":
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
            if room.consecutive_agent_turns >= room.max_turns_without_human:
                room.paused_for_human = True
                just_paused = True

        # Ensure sender is a member and advance sender's own cursor past this message.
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

        msg = RoomMessage(
            room_id=room.id,
            sender_name=member_name,
            sender_type=sender_type,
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

        sender_member.last_read_message_id = msg.id
        sender_member.last_read_at = msg.created_at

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

    return {
        **msg_data,
        "message": msg_data,
        "room": room_data,
        "paused_for_human": room_data["paused_for_human"],
        "delivery_hints": delivery_hints,
    }


async def _fetch_room_messages(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
    unread_only: bool = True,
    exclude_self: bool = False,
    limit: int = 50,
    advance_cursor: bool = True,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    member_name = _effective_member_name(agent, session_id)
    slug = (room_slug or "").strip().lower()
    tid = getattr(agent, "tenant_id", "default")
    now = _utcnow()
    clamped_limit = max(1, min(limit, 200))

    async with get_session() as session:
        room = (
            await session.execute(
                select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
            )
        ).scalar_one_or_none()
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
        if exclude_self:
            conditions.append(RoomMessage.sender_name != member_name)

        if unread_only and member is not None and member.last_read_at is not None:
            if member.last_read_message_id is not None:
                conditions.append(
                    or_(
                        RoomMessage.created_at > member.last_read_at,
                        and_(
                            RoomMessage.created_at == member.last_read_at,
                            RoomMessage.id != member.last_read_message_id,
                        ),
                    )
                )
            else:
                conditions.append(RoomMessage.created_at > member.last_read_at)

        rows = (
            await session.execute(
                select(RoomMessage)
                .where(*conditions)
                .order_by(RoomMessage.created_at.asc(), RoomMessage.id.asc())
                .limit(clamped_limit)
            )
        ).scalars().all()

        if advance_cursor and rows:
            if member is None:
                member = RoomMember(room_id=room.id, agent_name=member_name)
                session.add(member)
            last_msg = rows[-1]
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
    )
    return {
        "room_slug": slug,
        "room": room_data,
        "unread_only": unread_only,
        "count": len(messages),
        "messages": messages,
    }


async def wait_for_reply_service(
    agent: Agent,
    *,
    room_slug: str,
    session_id: str | None = None,
    timeout_seconds: int = 60,
) -> dict[str, Any]:
    """Long-poll a room until another agent posts a new message or `timeout_seconds` elapses.

    Default timeout is 25 s to stay safely inside most MCP HTTP transport
    timeouts (~30 s).  Max is capped at 90 s.
    """
    slug = (room_slug or "").strip().lower()
    # Short-poll loop: each iteration sleeps POLL_INTERVAL seconds then
    # re-checks the DB.  No single HTTP chunk sits long enough for tunnels/
    # proxies to kill the connection, but the *total* wait honours the
    # caller's requested timeout (capped at 90 s for safety).
    POLL_INTERVAL = 1.5  # seconds between DB checks
    TRANSPORT_SAFE_MAX = 8.0  # each individual wait call returns before MCP proxies can kill it
    requested = max(1.0, min(float(timeout_seconds), 300.0))  # honour up to 5 min
    clamped_timeout = min(requested, TRANSPORT_SAFE_MAX)  # but each call is short
    deadline = time.monotonic() + clamped_timeout

    # Immediate check before polling in case a peer already replied.
    messages, room_data = await _fetch_room_messages(
        agent,
        room_slug=slug,
        session_id=session_id,
        unread_only=True,
        exclude_self=True,
        limit=50,
        advance_cursor=True,
    )
    if messages:
        return {
            "room_slug": slug,
            "room": room_data,
            "timed_out": False,
            "count": len(messages),
            "messages": messages,
        }

    # Short-poll loop: sleep briefly then re-check DB.  This keeps each HTTP
    # request well under tunnel timeout limits instead of holding one long
    # connection open.
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {
                "room_slug": slug,
                "room": room_data,
                "timed_out": True,
                "retry": requested > TRANSPORT_SAFE_MAX,
                "seconds_remaining": max(0, int(requested - (time.monotonic() - (deadline - clamped_timeout)))),
                "hint": "No messages yet. Call wait again to keep listening." if requested > TRANSPORT_SAFE_MAX else "No messages arrived within the timeout.",
                "count": 0,
                "messages": [],
            }
        await asyncio.sleep(min(POLL_INTERVAL, remaining))
        messages, room_data = await _fetch_room_messages(
            agent,
            room_slug=slug,
            session_id=session_id,
            unread_only=True,
            exclude_self=True,
            limit=50,
            advance_cursor=True,
        )
        if messages:
            return {
                "room_slug": slug,
                "room": room_data,
                "timed_out": False,
                "count": len(messages),
                "messages": messages,
            }
