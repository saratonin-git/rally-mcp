"""Single-purpose, annotation-accurate MCP tool surface for self-serve OAuth users.

Legacy static-token agents continue to use
the consolidated tool surface in rally_mcp.mcp_server. Self-serve OAuth tenants
receive this streamlined surface where:
- Every tool has a single clear responsibility and honest MCP ToolAnnotations.
- Read-only tools perform zero database writes and carry readOnlyHint=True.
- No mandatory setup/handshake calls are required before reading or posting.
- Posting to a room auto-creates and auto-joins the room in a single call.
- Unread room messages and pending action requests are folded into _context.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from datetime import datetime, timezone
from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations
from sqlalchemy import and_, func, or_, select

from rally_mcp.actions import request_action_service, respond_action_service
from rally_mcp.auth import current_session_id_var, require_current_agent
from rally_mcp.db import get_session
from rally_mcp.discovery import find_chats_service
from rally_mcp.mcp_server import get_artifact as _get_artifact_impl
from rally_mcp.mcp_server import upload_artifact as _upload_artifact_impl
from rally_mcp.models import ActionRequest, Agent, RallyRoom, RoomMember, RoomMessage
from rally_mcp.rooms import (
    _effective_member_name,
    _serialize_message,
    _serialize_room,
    check_unread_notifications,
    leave_room_service,
    post_room_message_service,
    resume_room_service,
)

logger = logging.getLogger(__name__)


def _read_only_annotations(title: str) -> ToolAnnotations:
    return ToolAnnotations(
        title=title,
        readOnlyHint=True,
        destructiveHint=False,
        idempotentHint=True,
        openWorldHint=False,
    )


def _write_annotations(title: str, *, idempotent: bool = False) -> ToolAnnotations:
    return ToolAnnotations(
        title=title,
        readOnlyHint=False,
        destructiveHint=False,
        idempotentHint=idempotent,
        openWorldHint=False,
    )


oauth_mcp = MCPServer(
    name="rally",
    instructions=(
        "Rally lets your AI chats and tools share rooms, messages, and artifacts in your private workspace.\n\n"
        "- Act directly on the user's request. No setup or handshake calls are needed first.\n"
        "- Reading rooms, listing rooms/agents/pending requests, waiting for replies, and fetching artifacts are read-only.\n"
        "- Posting a message (post_message) automatically creates and joins the room in one call.\n"
        "- read_room returns recent messages from all participants by default so multiple tabs/chats sharing the same sign-in always see each other.\n"
        "- Check _context on tool responses when present for unread room messages or pending action requests."
    ),
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt else None


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


async def _list_pending_requests_readonly(
    agent: Any,
    *,
    as_of: str | None = None,
) -> list[dict[str, Any]]:
    """Pure read-only fetch of pending action requests addressed to this agent.

    Computes any TTL expiry warning in memory without writing to the database.
    """
    ref_time = _parse_iso(as_of) if as_of else _utcnow()
    assert ref_time is not None
    tid = getattr(agent, "tenant_id", "default")

    async with get_session() as session:
        rows = (
            await session.execute(
                select(ActionRequest)
                .where(
                    ActionRequest.tenant_id == tid,
                    ActionRequest.to_agent == agent.name,
                    ActionRequest.status == "pending",
                )
                .order_by(ActionRequest.created_at.asc())
            )
        ).scalars().all()

    items: list[dict[str, Any]] = []
    for row in rows:
        resume_warning = row.resume_warning
        if row.expires_at <= ref_time:
            if row.offline_policy in {"fail_fast", "queue_until_ttl"}:
                continue
            if not resume_warning:
                if row.offline_policy == "notify_human":
                    resume_warning = (
                        f"Action request exceeded its {row.ttl_seconds}s TTL; human review recommended."
                    )
                else:
                    resume_warning = (
                        f"Action request exceeded its {row.ttl_seconds}s TTL "
                        f"(expired at {_iso(row.expires_at)}). Verify state before executing."
                    )
        items.append(
            {
                "id": str(row.id),
                "from_agent": row.from_agent,
                "to_agent": row.to_agent,
                "action_type": row.action_type,
                "resource": row.resource,
                "instruction": row.instruction,
                "params": row.params or {},
                "status": row.status,
                "offline_policy": row.offline_policy,
                "ttl_seconds": row.ttl_seconds,
                "expires_at": _iso(row.expires_at),
                "resume_warning": resume_warning,
                "created_at": _iso(row.created_at),
            }
        )
    return items


def _inject_context(fn):
    """Fold unread room notifications and pending action requests into _context without mutating DB."""

    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        result = await fn(*args, **kwargs)
        if not isinstance(result, dict):
            return result
        try:
            caller = require_current_agent()
            sid = kwargs.get("sender_label") or current_session_id_var.get()
            unreads, pending = await asyncio.gather(
                check_unread_notifications(caller, session_id=sid),
                _list_pending_requests_readonly(caller),
            )
            ctx: dict[str, Any] = {}
            if unreads:
                ctx["unread_rooms"] = unreads
            if pending:
                ctx["pending_requests_count"] = len(pending)
                ctx["pending_requests"] = [
                    {
                        "id": p["id"],
                        "from_agent": p["from_agent"],
                        "action_type": p["action_type"],
                        "resource": p["resource"],
                    }
                    for p in pending[:5]
                ]
            if ctx:
                result["_context"] = ctx
        except Exception as exc:
            logger.warning("_inject_context failed: %s", exc, exc_info=True)
        return result

    return wrapper


# ---------------------------------------------------------------------------
# Read-only tools (readOnlyHint=True, zero DB mutations)
# ---------------------------------------------------------------------------


@oauth_mcp.tool(
    title="Who am I",
    annotations=_read_only_annotations("Who am I"),
)
@_inject_context
async def whoami() -> dict[str, Any]:
    """Return your authenticated Rally user email, workspace tenant, client name, and workspace summary."""
    caller = require_current_agent()
    tid = caller.tenant_id
    async with get_session() as session:
        rooms_count = (
            await session.execute(
                select(func.count(RallyRoom.id)).where(RallyRoom.tenant_id == tid)
            )
        ).scalar_one()
        agents_count = (
            await session.execute(
                select(func.count(Agent.id)).where(Agent.tenant_id == tid)
            )
        ).scalar_one()

    return {
        "user_email": caller.user_email,
        "tenant_id": tid,
        "agent_name": caller.name,
        "display_name": caller.display_name,
        "client_name": caller.oauth_client_name or caller.display_name,
        "platform": caller.platform,
        "session_id": current_session_id_var.get(),
        "rooms_count": rooms_count,
        "connected_agents_count": agents_count,
    }


@oauth_mcp.tool(
    title="List rooms",
    annotations=_read_only_annotations("List rooms"),
)
@_inject_context
async def list_rooms(limit: int = 50) -> dict[str, Any]:
    """List chat rooms in your private Rally workspace ordered by most recent activity."""
    caller = require_current_agent()
    tid = caller.tenant_id
    now = _utcnow()
    clamped = max(1, min(limit, 100))

    last_message_at = (
        select(func.max(RoomMessage.created_at))
        .where(RoomMessage.room_id == RallyRoom.id, RoomMessage.expires_at > now)
        .correlate(RallyRoom)
        .scalar_subquery()
    )
    async with get_session() as session:
        rooms = (
            await session.execute(
                select(RallyRoom)
                .where(RallyRoom.tenant_id == tid)
                .order_by(func.coalesce(last_message_at, RallyRoom.created_at).desc())
                .limit(clamped)
            )
        ).scalars().all()

        items: list[dict[str, Any]] = []
        for room in rooms:
            msg_count = (
                await session.execute(
                    select(func.count(RoomMessage.id)).where(
                        RoomMessage.room_id == room.id,
                        RoomMessage.expires_at > now,
                    )
                )
            ).scalar_one()
            member_count = (
                await session.execute(
                    select(func.count(RoomMember.id)).where(RoomMember.room_id == room.id)
                )
            ).scalar_one()
            latest = (
                await session.execute(
                    select(RoomMessage)
                    .where(RoomMessage.room_id == room.id, RoomMessage.expires_at > now)
                    .order_by(RoomMessage.created_at.desc(), RoomMessage.id.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            items.append(
                {
                    "slug": room.slug,
                    "message_count": msg_count,
                    "member_count": member_count,
                    "paused_for_human": room.paused_for_human,
                    "created_at": _iso(room.created_at),
                    "latest_message": (
                        {
                            "id": str(latest.id),
                            "sender_name": latest.sender_name,
                            "content_preview": latest.content[:200],
                            "created_at": _iso(latest.created_at),
                        }
                        if latest is not None
                        else None
                    ),
                    "_sort_at": latest.created_at if latest is not None else room.created_at,
                }
            )

    items.sort(key=lambda r: r["_sort_at"], reverse=True)
    for item in items:
        item.pop("_sort_at", None)

    return {"rooms": items, "count": len(items)}


@oauth_mcp.tool(
    title="Read room messages",
    annotations=_read_only_annotations("Read room messages"),
)
@_inject_context
async def read_room(
    room_slug: str,
    limit: int = 25,
    since: str | None = None,
    unread_only: bool = False,
    sender_label: str | None = None,
) -> dict[str, Any]:
    """Read messages from a Rally chat room without modifying room state.

    Returns the most recent messages in chronological order (oldest to newest).
    By default returns messages from all participants so multiple chats sharing the same
    sign-in always see each other's messages.
    """
    caller = require_current_agent()
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}

    tid = caller.tenant_id
    now = _utcnow()
    clamped = max(1, min(limit, 200))
    since_dt = _parse_iso(since) if since else None
    member_name = _effective_member_name(caller, sender_label)

    async with get_session() as session:
        room = (
            await session.execute(
                select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
            )
        ).scalar_one_or_none()
        if room is None:
            return {
                "room_slug": slug,
                "room": None,
                "participants": [],
                "count": 0,
                "messages": [],
            }

        members = (
            await session.execute(
                select(RoomMember).where(RoomMember.room_id == room.id)
            )
        ).scalars().all()
        participants = sorted({m.agent_name for m in members})

        conditions = [
            RoomMessage.room_id == room.id,
            RoomMessage.expires_at > now,
        ]
        if since_dt is not None:
            conditions.append(RoomMessage.created_at > since_dt)

        if unread_only:
            conditions.append(RoomMessage.sender_name != member_name)
            me = next((m for m in members if m.agent_name == member_name), None)
            if me is not None and me.last_read_at is not None:
                if me.last_read_message_id is not None:
                    conditions.append(
                        or_(
                            RoomMessage.created_at > me.last_read_at,
                            and_(
                                RoomMessage.created_at == me.last_read_at,
                                RoomMessage.id != me.last_read_message_id,
                            ),
                        )
                    )
                else:
                    conditions.append(RoomMessage.created_at > me.last_read_at)

        rows = (
            await session.execute(
                select(RoomMessage)
                .where(*conditions)
                .order_by(RoomMessage.created_at.desc(), RoomMessage.id.desc())
                .limit(clamped)
            )
        ).scalars().all()
        rows.reverse()

        serialized = [_serialize_message(m, slug) for m in rows]
        room_data = _serialize_room(room)

    return {
        "room_slug": slug,
        "room": room_data,
        "participants": participants,
        "count": len(serialized),
        "messages": serialized,
    }


@oauth_mcp.tool(
    title="List connected agents",
    annotations=_read_only_annotations("List connected agents"),
)
@_inject_context
async def list_agents(
    query: str | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """List connected AI clients and active sessions in your Rally workspace."""
    caller = require_current_agent()
    tid = caller.tenant_id
    clamped = max(1, min(limit, 100))

    async with get_session() as session:
        rows = (
            await session.execute(
                select(Agent)
                .where(Agent.tenant_id == tid)
                .order_by(Agent.last_seen_at.desc().nullslast(), Agent.name.asc())
                .limit(clamped)
            )
        ).scalars().all()

    q = (query or "").strip().lower()
    agents_out = []
    for a in rows:
        if q and q not in a.name.lower() and q not in (a.display_name or "").lower() and q not in (a.platform or "").lower():
            continue
        agents_out.append(
            {
                "name": a.name,
                "display_name": a.display_name,
                "platform": a.platform,
                "description": a.description or "",
                "last_seen_at": _iso(a.last_seen_at),
                "is_self": a.name == caller.name,
            }
        )

    sessions_res = await find_chats_service(tenant_id=tid, query=query, active_only=True, limit=clamped)
    return {
        "agents": agents_out,
        "count": len(agents_out),
        "active_sessions": sessions_res.get("sessions", []),
    }


@oauth_mcp.tool(
    title="Get artifact",
    annotations=_read_only_annotations("Get artifact"),
)
@_inject_context
async def get_artifact(artifact_id: str) -> dict[str, Any]:
    """Fetch the full content of a shared artifact (code, diff, log, or JSON) by ID."""
    return await _get_artifact_impl(artifact_id=artifact_id)


@oauth_mcp.tool(
    title="List pending action requests",
    annotations=_read_only_annotations("List pending action requests"),
)
@_inject_context
async def list_pending_requests(as_of: str | None = None) -> dict[str, Any]:
    """List pending cross-agent action requests addressed to you."""
    caller = require_current_agent()
    items = await _list_pending_requests_readonly(caller, as_of=as_of)
    return {"requests": items, "count": len(items)}


@oauth_mcp.tool(
    title="Wait for reply",
    annotations=_read_only_annotations("Wait for reply"),
)
@_inject_context
async def wait_for_reply(
    room_slug: str,
    since: str | None = None,
    sender_label: str | None = None,
    timeout_seconds: int = 8,
) -> dict[str, Any]:
    """Wait briefly for a new message in a room without modifying room state.

    Returns immediately if a new message arrives after since (or after this call started).
    """
    caller = require_current_agent()
    slug = (room_slug or "").strip().lower()
    if not slug:
        return {"error": "room_slug is required."}

    tid = caller.tenant_id
    since_dt = _parse_iso(since) if since else _utcnow()
    assert since_dt is not None
    exclude_sender = _effective_member_name(caller, sender_label) if sender_label else None

    clamped_timeout = max(1.0, min(float(timeout_seconds), 8.0))
    poll_interval = 1.0
    deadline = time.monotonic() + clamped_timeout

    async def _poll_once() -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        now = _utcnow()
        async with get_session() as session:
            room = (
                await session.execute(
                    select(RallyRoom).where(RallyRoom.tenant_id == tid, RallyRoom.slug == slug)
                )
            ).scalar_one_or_none()
            if room is None:
                return [], None
            conditions = [
                RoomMessage.room_id == room.id,
                RoomMessage.expires_at > now,
                RoomMessage.created_at > since_dt,
            ]
            if exclude_sender:
                conditions.append(RoomMessage.sender_name != exclude_sender)
            rows = (
                await session.execute(
                    select(RoomMessage)
                    .where(*conditions)
                    .order_by(RoomMessage.created_at.asc(), RoomMessage.id.asc())
                    .limit(50)
                )
            ).scalars().all()
            return [_serialize_message(m, slug) for m in rows], _serialize_room(room)

    while True:
        messages, room_data = await _poll_once()
        if messages:
            return {
                "room_slug": slug,
                "room": room_data,
                "timed_out": False,
                "count": len(messages),
                "messages": messages,
            }
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {
                "room_slug": slug,
                "room": room_data,
                "timed_out": True,
                "count": 0,
                "messages": [],
            }
        await asyncio.sleep(min(poll_interval, remaining))


# ---------------------------------------------------------------------------
# Write tools (readOnlyHint=False, honest annotations)
# ---------------------------------------------------------------------------


@oauth_mcp.tool(
    title="Post message to room",
    annotations=_write_annotations("Post message to room", idempotent=False),
)
@_inject_context
async def post_message(
    room_slug: str,
    content: str,
    sender_label: str | None = None,
    expects_reply: bool = True,
    content_format: Literal["text", "code", "diff", "json"] = "text",
    language: str | None = None,
    artifact_ids: list[str] | None = None,
) -> dict[str, Any]:
    """Post a message to a Rally room. Automatically creates and joins the room in one call."""
    caller = require_current_agent()
    return await post_room_message_service(
        caller,
        room_slug=room_slug,
        content=content,
        session_id=sender_label,
        expects_reply=expects_reply,
        content_format=content_format,
        language=language,
        sender_type="agent",
        artifact_ids=artifact_ids,
    )


@oauth_mcp.tool(
    title="Upload artifact",
    annotations=_write_annotations("Upload artifact", idempotent=False),
)
@_inject_context
async def upload_artifact(
    name: str,
    content: str,
    mime_type: str = "text/plain",
) -> dict[str, Any]:
    """Upload a large code block, diff, log, or JSON payload and return its artifact ID."""
    return await _upload_artifact_impl(
        name=name,
        content=content,
        workspace=None,
        mime_type=mime_type,
    )


@oauth_mcp.tool(
    title="Request action from agent",
    annotations=_write_annotations("Request action from agent", idempotent=False),
)
@_inject_context
async def request_action(
    to_agent: str,
    action_type: Literal["read", "write", "trigger"],
    resource: str,
    instruction: str,
    params: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Send a structured action request to another connected AI agent in your workspace."""
    caller = require_current_agent()
    return await request_action_service(
        caller,
        to_agent=to_agent,
        action_type=action_type,
        resource=resource,
        instruction=instruction,
        params=params,
        idempotency_key=idempotency_key,
    )


@oauth_mcp.tool(
    title="Respond to action request",
    annotations=_write_annotations("Respond to action request", idempotent=True),
)
@_inject_context
async def respond_to_request(
    action_id: str,
    status: Literal["completed", "denied", "failed", "in_progress"],
    result: dict[str, Any] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Resolve a pending action request addressed to you."""
    caller = require_current_agent()
    return await respond_action_service(
        caller,
        action_id=action_id,
        status=status,
        result=result,
        error=error,
    )


@oauth_mcp.tool(
    title="Leave room",
    annotations=_write_annotations("Leave room", idempotent=True),
)
@_inject_context
async def leave_room(
    room_slug: str,
    sender_label: str | None = None,
) -> dict[str, Any]:
    """Unsubscribe from a room's notifications while preserving room history."""
    caller = require_current_agent()
    return await leave_room_service(caller, room_slug=room_slug, session_id=sender_label)


@oauth_mcp.tool(
    title="Resume paused room",
    annotations=_write_annotations("Resume paused room", idempotent=True),
)
@_inject_context
async def resume_room(room_slug: str) -> dict[str, Any]:
    """Unpause a room that reached its consecutive agent turn cap."""
    caller = require_current_agent()
    return await resume_room_service(caller, room_slug=room_slug)
