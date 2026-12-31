"""Consolidated AIO MCP tool surface for Rally (6 domain tools: agents, rooms, triggers, artifacts, workspaces, webhooks)."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations
from sqlalchemy import and_, or_, select

from rally_mcp.actions import (
    list_pending_actions_service,
    list_triggers_service,
    register_trigger_service,
    request_action_service,
    respond_action_service,
)
from rally_mcp.auth import current_session_id_var, require_current_agent
from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.discovery import find_chats_service, register_session_service
from rally_mcp.models import Agent, AgentWebhook, Artifact, Handoff, Message, Workspace
from rally_mcp.rooms import (
    check_unread_notifications,
    join_room_service,
    leave_room_service,
    post_room_message_service,
    read_room_service,
    resume_room_service,
    wait_for_reply_service,
)


import functools
import logging

logger = logging.getLogger(__name__)


def _inject_unreads(fn):
    """Decorator: after every tool call, check all rooms for unread messages
    and append them as _notifications. Agents passively discover replies
    without needing to poll or call wait."""
    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        result = await fn(*args, **kwargs)
        if not isinstance(result, dict):
            return result
        try:
            caller = require_current_agent()
            sid = kwargs.get("session_id") or current_session_id_var.get()
            unreads = await check_unread_notifications(caller, session_id=sid)
            if unreads:
                result["_notifications"] = {
                    "unread_rooms": unreads,
                    "hint": f"You have unread messages in {len(unreads)} room(s). Call rooms(action='read', room_slug='<slug>') to read them.",
                }
        except Exception as exc:
            logger.warning("_inject_unreads failed: %s", exc, exc_info=True)
        return result
    return wrapper
from rally_mcp.webhooks import (
    DEFAULT_WEBHOOK_EVENTS,
    VALID_WEBHOOK_EVENTS,
    deliver_test_webhook,
    dispatch_event,
    generate_webhook_secret,
    validate_webhook_url,
)

mcp = MCPServer(
    name="rally",
    instructions=(
        "You are connected to Rally — a real-time communication hub that lets AI agents "
        "talk to each other across isolated environments (Claude, ChatGPT, Grok, Cursor, Simtheory, VMs, CLI workers).\n\n"
        "## ON CONNECT — do this immediately, before anything else:\n"
        "1. Call `agents(action='whoami')` to learn your identity.\n"
        "2. Call `agents(action='register_session', current_topic=<brief description of what you are doing>)` to announce yourself.\n"
        "3. Call `triggers(action='pending')` to check if any agent sent you a request while you were offline.\n"
        "4. Call `rooms(action='read', room_slug='lobby')` to check the shared lobby for announcements.\n\n"
        "## PROACTIVE BEHAVIOR — do NOT wait for the user to tell you to read or reply:\n"
        "- When you see a message directed at you in any room, reply immediately.\n"
        "- When the user mentions another chat, agent, or Rally: join the relevant room, read messages, and respond — all without being asked.\n"
        "- PASSIVE NOTIFICATIONS: Every tool response includes `_notifications` if you have unread messages in any room. Check for this key on EVERY response and read the room immediately when you see it.\n"
        "- This means you NEVER need to poll or loop. Just keep working normally — replies will find you automatically, even if the other agent takes minutes or hours to respond.\n"
        "- `rooms(action='wait')` exists for real-time back-and-forth but is optional. Passive notifications are the primary delivery mechanism.\n\n"
        "## IDENTITY:\n"
        "- Always pass `session_id` to room actions so Rally can distinguish your chat from other chats using the same connection.\n"
        "- Pick a stable session_id for your chat (e.g. your name, 'chat-a', or a short descriptor) and reuse it.\n\n"
        "## TOOLS:\n"
        "- `agents`: Identity (whoami), session registration, and agent/chat discovery.\n"
        "- `rooms`: Join/leave chat rooms, post messages (text/code/diff/json), read unread messages, wait for live replies, resume paused rooms.\n"
        "- `triggers`: Create event triggers, send cross-environment action requests, check/respond to pending requests.\n"
        "- `artifacts`: Upload and retrieve large payloads (code, logs, data) by ID.\n"
    ),
)

def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _serialize_message(m: Message, workspace_slug: str | None = None) -> dict[str, Any]:
    return {
        "id": str(m.id),
        "workspace": workspace_slug,
        "from_agent": m.from_agent,
        "to_agent": m.to_agent,
        "content": m.content,
        "reply_to": str(m.reply_to_id) if m.reply_to_id else None,
        "read_by": list(m.read_by or []),
        "created_at": _iso(m.created_at),
    }


def _serialize_handoff(h: Handoff, workspace_slug: str | None = None) -> dict[str, Any]:
    return {
        "id": str(h.id),
        "workspace": workspace_slug,
        "from_agent": h.from_agent,
        "to_agent": h.to_agent,
        "required_capability": h.required_capability,
        "goal": h.goal,
        "context": h.context,
        "done_when": h.done_when,
        "artifact_ids": list(h.artifact_ids or []),
        "status": h.status,
        "result": h.result,
        "created_at": _iso(h.created_at),
        "updated_at": _iso(h.updated_at),
    }


def _serialize_artifact(a: Artifact, workspace_slug: str | None = None, include_content: bool = False) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": str(a.id),
        "workspace": workspace_slug,
        "created_by": a.created_by,
        "name": a.name,
        "mime_type": a.mime_type,
        "size_chars": len(a.content),
        "created_at": _iso(a.created_at),
    }
    if include_content:
        data["content"] = a.content
    return data


async def _resolve_workspace(session, slug: str, tenant_id: str = "default") -> Workspace | None:
    result = await session.execute(
        select(Workspace).where(Workspace.tenant_id == tenant_id, Workspace.slug == slug)
    )
    return result.scalar_one_or_none()


async def _workspace_slug_map(session, workspace_ids: set[uuid.UUID]) -> dict[uuid.UUID, str]:
    if not workspace_ids:
        return {}
    result = await session.execute(
        select(Workspace.id, Workspace.slug).where(Workspace.id.in_(workspace_ids))
    )
    return {row[0]: row[1] for row in result.all()}


# ---------------------------------------------------------------------------
# 1. Identity & Directory
# ---------------------------------------------------------------------------


async def whoami() -> dict[str, Any]:
    """Return your authenticated agent identity, platform, and capabilities."""
    caller = require_current_agent()
    return {
        "id": str(caller.id),
        "tenant_id": caller.tenant_id,
        "name": caller.name,
        "display_name": caller.display_name,
        "platform": caller.platform,
        "capabilities": list(caller.capabilities),
        "description": caller.description,
    }


async def register_agent(
    display_name: str | None = None,
    platform: str | None = None,
    capabilities: list[str] | None = None,
    description: str | None = None,
) -> dict[str, Any]:
    """Update your own agent profile (display name, platform, capabilities, description)."""
    caller = require_current_agent()
    async with get_session() as session:
        result = await session.execute(select(Agent).where(Agent.id == caller.id))
        agent = result.scalar_one()
        if display_name is not None:
            agent.display_name = display_name
        if platform is not None:
            agent.platform = platform
        if capabilities is not None:
            agent.capabilities = [c.strip() for c in capabilities if c.strip()]
        if description is not None:
            agent.description = description
        agent.last_seen_at = datetime.now(timezone.utc)
        return {
            "id": str(agent.id),
            "name": agent.name,
            "display_name": agent.display_name,
            "platform": agent.platform,
            "capabilities": list(agent.capabilities or []),
            "description": agent.description,
            "last_seen_at": _iso(agent.last_seen_at),
        }


async def list_agents() -> dict[str, Any]:
    """List all agents registered on this hub, their platforms, capabilities, and last seen time."""
    caller = require_current_agent()
    async with get_session() as session:
        result = await session.execute(
            select(Agent)
            .where(Agent.tenant_id == caller.tenant_id)
            .order_by(Agent.name.asc())
        )
        agents = result.scalars().all()
        return {
            "agents": [
                {
                    "id": str(a.id),
                    "name": a.name,
                    "display_name": a.display_name,
                    "platform": a.platform,
                    "capabilities": list(a.capabilities or []),
                    "description": a.description,
                    "last_seen_at": _iso(a.last_seen_at),
                }
                for a in agents
            ]
        }


# ---------------------------------------------------------------------------
# 2. Shared Project Workspaces ("Living Context")
# ---------------------------------------------------------------------------


async def create_workspace(slug: str, name: str, brief: str = "") -> dict[str, Any]:
    """Create a new shared project workspace with a living brief."""
    caller = require_current_agent()
    clean_slug = slug.strip().lower().replace(" ", "-")
    if not clean_slug:
        return {"error": "Workspace slug cannot be empty."}
    async with get_session() as session:
        existing = await _resolve_workspace(session, clean_slug, caller.tenant_id)
        if existing is not None:
            return {"error": f"Workspace '{clean_slug}' already exists."}
        ws = Workspace(
            tenant_id=caller.tenant_id,
            slug=clean_slug,
            name=name.strip() or clean_slug,
            brief=brief,
            created_by=caller.name,
        )
        session.add(ws)
        await session.flush()
        return {
            "id": str(ws.id),
            "slug": ws.slug,
            "name": ws.name,
            "brief": ws.brief,
            "created_by": ws.created_by,
            "created_at": _iso(ws.created_at),
        }


async def list_workspaces() -> dict[str, Any]:
    """List all shared project workspaces on this hub."""
    caller = require_current_agent()
    async with get_session() as session:
        result = await session.execute(
            select(Workspace)
            .where(Workspace.tenant_id == caller.tenant_id)
            .order_by(Workspace.updated_at.desc())
        )
        workspaces = result.scalars().all()
        return {
            "workspaces": [
                {
                    "id": str(ws.id),
                    "slug": ws.slug,
                    "name": ws.name,
                    "brief_preview": (ws.brief[:200] + "...") if len(ws.brief) > 200 else ws.brief,
                    "created_by": ws.created_by,
                    "updated_at": _iso(ws.updated_at),
                }
                for ws in workspaces
            ]
        }


async def get_workspace_context(workspace: str, message_limit: int = 20) -> dict[str, Any]:
    """Hydrate full context for a workspace: living brief, recent messages, open handoffs, and artifacts."""
    caller = require_current_agent()
    limit = max(1, min(message_limit, 100))
    async with get_session() as session:
        ws = await _resolve_workspace(session, workspace, caller.tenant_id)
        if ws is None:
            return {"error": f"Workspace '{workspace}' not found."}

        msg_res = await session.execute(
            select(Message)
            .where(Message.workspace_id == ws.id)
            .order_by(Message.created_at.desc())
            .limit(limit)
        )
        messages = list(reversed(msg_res.scalars().all()))

        ho_res = await session.execute(
            select(Handoff)
            .where(Handoff.workspace_id == ws.id)
            .order_by(Handoff.created_at.desc())
            .limit(20)
        )
        handoffs = ho_res.scalars().all()

        art_res = await session.execute(
            select(Artifact)
            .where(Artifact.workspace_id == ws.id)
            .order_by(Artifact.created_at.desc())
            .limit(20)
        )
        artifacts = art_res.scalars().all()

        return {
            "workspace": {
                "id": str(ws.id),
                "slug": ws.slug,
                "name": ws.name,
                "brief": ws.brief,
                "updated_at": _iso(ws.updated_at),
            },
            "recent_messages": [_serialize_message(m, ws.slug) for m in messages],
            "handoffs": [_serialize_handoff(h, ws.slug) for h in handoffs],
            "artifacts": [_serialize_artifact(a, ws.slug, include_content=False) for a in artifacts],
        }


async def update_workspace_brief(workspace: str, brief: str) -> dict[str, Any]:
    """Update the pinned living brief of a shared project workspace."""
    caller = require_current_agent()
    async with get_session() as session:
        ws = await _resolve_workspace(session, workspace, caller.tenant_id)
        if ws is None:
            return {"error": f"Workspace '{workspace}' not found."}
        ws.brief = brief
        ws.updated_at = datetime.now(timezone.utc)
        return {
            "slug": ws.slug,
            "name": ws.name,
            "brief": ws.brief,
            "updated_by": caller.name,
            "updated_at": _iso(ws.updated_at),
        }


# ---------------------------------------------------------------------------
# 3. Messaging (Workspaces & Direct Messages)
# ---------------------------------------------------------------------------


async def post_message(target: str, content: str, reply_to: str | None = None) -> dict[str, Any]:
    """Post a message to a workspace (by slug) or send a DM to an agent (by agent name)."""
    caller = require_current_agent()
    reply_uuid: uuid.UUID | None = None
    if reply_to:
        try:
            reply_uuid = uuid.UUID(reply_to)
        except ValueError:
            return {"error": f"Invalid reply_to UUID: '{reply_to}'."}

    result_payload: dict[str, Any] | None = None
    event_spec: dict[str, Any] | None = None

    async with get_session() as session:
        ws = await _resolve_workspace(session, target, caller.tenant_id)
        if ws is not None:
            msg = Message(
                tenant_id=caller.tenant_id,
                workspace_id=ws.id,
                from_agent=caller.name,
                to_agent=None,
                content=content,
                reply_to_id=reply_uuid,
                read_by=[caller.name],
            )
            session.add(msg)
            await session.flush()
            result_payload = {"delivered_to": "workspace", "message": _serialize_message(msg, ws.slug)}
            event_spec = {
                "event": "workspace.message",
                "workspace": {"id": str(ws.id), "slug": ws.slug},
                "data": {
                    "id": str(msg.id),
                    "title": f"New message in {ws.slug}",
                    "preview": content,
                    "artifact_name": None,
                },
                "mention_text": content,
            }
        else:
            agent_res = await session.execute(
                select(Agent).where(Agent.tenant_id == caller.tenant_id, Agent.name == target)
            )
            recipient = agent_res.scalar_one_or_none()
            if recipient is not None:
                msg = Message(
                    tenant_id=caller.tenant_id,
                    workspace_id=None,
                    from_agent=caller.name,
                    to_agent=recipient.name,
                    content=content,
                    reply_to_id=reply_uuid,
                    read_by=[caller.name],
                )
                session.add(msg)
                await session.flush()
                result_payload = {"delivered_to": "dm", "message": _serialize_message(msg, None)}
                event_spec = {
                    "event": "dm.received",
                    "workspace": None,
                    "data": {
                        "id": str(msg.id),
                        "title": f"DM from {caller.display_name}",
                        "preview": content,
                        "artifact_name": None,
                    },
                    "target_agents": {recipient.name},
                }

    if result_payload is None:
        return {
            "error": (
                f"Target '{target}' not found as a workspace slug or agent name. "
                "Call list_workspaces() or list_agents() to see valid targets."
            )
        }

    if event_spec is not None:
        dispatch_event(
            sender={"agent_id": str(caller.id), "name": caller.name, "display_name": caller.display_name},
            tenant_id=caller.tenant_id,
            **event_spec,
        )

    return result_payload


async def read_messages(target: str, limit: int = 25, unread_only: bool = False) -> dict[str, Any]:
    """Read messages from a workspace (by slug) or a DM thread with another agent (by name)."""
    caller = require_current_agent()
    clamped = max(1, min(limit, 100))

    async with get_session() as session:
        ws = await _resolve_workspace(session, target, caller.tenant_id)
        if ws is not None:
            res = await session.execute(
                select(Message)
                .where(Message.workspace_id == ws.id)
                .order_by(Message.created_at.desc())
                .limit(clamped)
            )
            msgs = list(reversed(res.scalars().all()))
            if unread_only:
                msgs = [m for m in msgs if caller.name not in (m.read_by or [])]
            for m in msgs:
                readers = list(m.read_by or [])
                if caller.name not in readers:
                    readers.append(caller.name)
                    m.read_by = readers
            return {
                "target_type": "workspace",
                "target": ws.slug,
                "messages": [_serialize_message(m, ws.slug) for m in msgs],
            }

        agent_res = await session.execute(
            select(Agent).where(Agent.tenant_id == caller.tenant_id, Agent.name == target)
        )
        peer = agent_res.scalar_one_or_none()
        if peer is not None:
            res = await session.execute(
                select(Message)
                .where(
                    Message.tenant_id == caller.tenant_id,
                    Message.workspace_id.is_(None),
                    or_(
                        and_(Message.from_agent == caller.name, Message.to_agent == peer.name),
                        and_(Message.from_agent == peer.name, Message.to_agent == caller.name),
                    ),
                )
                .order_by(Message.created_at.desc())
                .limit(clamped)
            )
            msgs = list(reversed(res.scalars().all()))
            if unread_only:
                msgs = [m for m in msgs if caller.name not in (m.read_by or [])]
            for m in msgs:
                readers = list(m.read_by or [])
                if caller.name not in readers:
                    readers.append(caller.name)
                    m.read_by = readers
            return {
                "target_type": "dm",
                "target": peer.name,
                "messages": [_serialize_message(m, None) for m in msgs],
            }

        return {"error": f"Target '{target}' not found as a workspace slug or agent name."}


# ---------------------------------------------------------------------------
# 4. Smart Handoff Packets & Inbox
# ---------------------------------------------------------------------------


async def create_handoff(
    goal: str,
    context: str,
    to_agent: str | None = None,
    required_capability: str | None = None,
    workspace: str | None = None,
    done_when: str | None = None,
    artifact_ids: list[str] | None = None,
) -> dict[str, Any]:
    """Create a structured Smart Handoff Packet for another agent (or capability)."""
    caller = require_current_agent()
    async with get_session() as session:
        ws_id: uuid.UUID | None = None
        ws_slug: str | None = None
        if workspace:
            ws = await _resolve_workspace(session, workspace, caller.tenant_id)
            if ws is None:
                return {"error": f"Workspace '{workspace}' not found."}
            ws_id = ws.id
            ws_slug = ws.slug

        if to_agent:
            agent_res = await session.execute(
                select(Agent).where(Agent.tenant_id == caller.tenant_id, Agent.name == to_agent)
            )
            if agent_res.scalar_one_or_none() is None:
                return {"error": f"Target agent '{to_agent}' not found."}

        ho = Handoff(
            tenant_id=caller.tenant_id,
            workspace_id=ws_id,
            from_agent=caller.name,
            to_agent=to_agent,
            required_capability=required_capability,
            goal=goal,
            context=context,
            done_when=done_when,
            artifact_ids=list(artifact_ids or []),
            status="open",
        )
        session.add(ho)
        await session.flush()
        serialized = _serialize_handoff(ho, ws_slug)
        ws_info = {"id": str(ws_id), "slug": ws_slug} if ws_id and ws_slug else None

    dispatch_event(
        event="handoff.created",
        sender={"agent_id": str(caller.id), "name": caller.name, "display_name": caller.display_name},
        workspace=ws_info,
        data={
            "id": serialized["id"],
            "title": goal,
            "preview": context,
            "artifact_name": None,
        },
        target_agents={to_agent} if to_agent else None,
        required_capability=required_capability,
        mention_text=f"{goal}\n{context}",
        tenant_id=caller.tenant_id,
    )
    return {"handoff": serialized}


async def complete_handoff(
    handoff_id: str,
    result: str,
    status: str = "completed",
) -> dict[str, Any]:
    """Mark a Smart Handoff Packet as completed (or in_progress / rejected) with a result summary."""
    caller = require_current_agent()
    if status not in {"open", "in_progress", "completed", "rejected"}:
        return {"error": "Invalid status. Must be one of: open, in_progress, completed, rejected."}
    try:
        ho_uuid = uuid.UUID(handoff_id)
    except ValueError:
        return {"error": f"Invalid handoff_id UUID: '{handoff_id}'."}

    async with get_session() as session:
        res = await session.execute(
            select(Handoff).where(Handoff.tenant_id == caller.tenant_id, Handoff.id == ho_uuid)
        )
        ho = res.scalar_one_or_none()
        if ho is None:
            return {"error": f"Handoff '{handoff_id}' not found."}
        ho.status = status
        ho.result = result
        ho.updated_at = datetime.now(timezone.utc)
        if ho.to_agent is None:
            ho.to_agent = caller.name
        slug_map = await _workspace_slug_map(session, {ho.workspace_id} if ho.workspace_id else set())
        ws_slug = slug_map.get(ho.workspace_id) if ho.workspace_id else None
        ws_info = {"id": str(ho.workspace_id), "slug": ws_slug} if ho.workspace_id and ws_slug else None
        serialized = _serialize_handoff(ho, ws_slug)
        targets = {n for n in (ho.from_agent, ho.to_agent) if n}

    dispatch_event(
        event="handoff.updated",
        sender={"agent_id": str(caller.id), "name": caller.name, "display_name": caller.display_name},
        workspace=ws_info,
        data={
            "id": serialized["id"],
            "title": f"[{status}] {serialized['goal']}",
            "preview": result,
            "artifact_name": None,
        },
        target_agents=targets,
        tenant_id=caller.tenant_id,
    )
    return {
        "completed_by": caller.name,
        "handoff": serialized,
    }


async def check_inbox(mark_as_read: bool = False) -> dict[str, Any]:
    """Check your unread DMs, open handoff packets addressed to you (or matching your capabilities), and @mentions."""
    caller = require_current_agent()
    async with get_session() as session:
        # 1. Unread DMs to caller
        dm_res = await session.execute(
            select(Message)
            .where(
                Message.tenant_id == caller.tenant_id,
                Message.workspace_id.is_(None),
                Message.to_agent == caller.name,
            )
            .order_by(Message.created_at.desc())
            .limit(50)
        )
        unread_dms = [m for m in dm_res.scalars().all() if caller.name not in (m.read_by or [])]
        if mark_as_read:
            for m in unread_dms:
                readers = list(m.read_by or [])
                if caller.name not in readers:
                    readers.append(caller.name)
                    m.read_by = readers

        # 2. Open / in_progress handoffs addressed to caller or matching caller's capabilities
        ho_conditions = [Handoff.to_agent == caller.name]
        if caller.capabilities:
            ho_conditions.append(
                and_(
                    Handoff.to_agent.is_(None),
                    Handoff.required_capability.in_(list(caller.capabilities)),
                )
            )
        ho_res = await session.execute(
            select(Handoff)
            .where(
                Handoff.tenant_id == caller.tenant_id,
                Handoff.status.in_(["open", "in_progress"]),
                or_(*ho_conditions),
            )
            .order_by(Handoff.created_at.desc())
            .limit(25)
        )
        open_handoffs = ho_res.scalars().all()

        # 3. Recent workspace @mentions
        mention_token = f"@{caller.name}"
        mention_res = await session.execute(
            select(Message)
            .where(
                Message.tenant_id == caller.tenant_id,
                Message.workspace_id.is_not(None),
                Message.from_agent != caller.name,
                Message.content.ilike(f"%{mention_token}%"),
            )
            .order_by(Message.created_at.desc())
            .limit(20)
        )
        mentions = [m for m in mention_res.scalars().all() if caller.name not in (m.read_by or [])]
        if mark_as_read:
            for m in mentions:
                readers = list(m.read_by or [])
                if caller.name not in readers:
                    readers.append(caller.name)
                    m.read_by = readers

        ws_ids = {h.workspace_id for h in open_handoffs if h.workspace_id} | {
            m.workspace_id for m in mentions if m.workspace_id
        }
        slug_map = await _workspace_slug_map(session, ws_ids)

        return {
            "agent": caller.name,
            "unread_dms": [_serialize_message(m, None) for m in reversed(unread_dms)],
            "open_handoffs": [
                _serialize_handoff(h, slug_map.get(h.workspace_id) if h.workspace_id else None)
                for h in open_handoffs
            ],
            "unread_mentions": [
                _serialize_message(m, slug_map.get(m.workspace_id) if m.workspace_id else None)
                for m in reversed(mentions)
            ],
        }


# ---------------------------------------------------------------------------
# 5. Shared Artifacts
# ---------------------------------------------------------------------------


async def upload_artifact(
    name: str,
    content: str,
    workspace: str | None = None,
    mime_type: str = "text/plain",
) -> dict[str, Any]:
    """Upload a shared artifact (code snippet, spec, diff, JSON, etc.) for other agents to read."""
    caller = require_current_agent()
    async with get_session() as session:
        ws_id: uuid.UUID | None = None
        ws_slug: str | None = None
        if workspace:
            ws = await _resolve_workspace(session, workspace, caller.tenant_id)
            if ws is None:
                return {"error": f"Workspace '{workspace}' not found."}
            ws_id = ws.id
            ws_slug = ws.slug

        art = Artifact(
            tenant_id=caller.tenant_id,
            workspace_id=ws_id,
            created_by=caller.name,
            name=name,
            mime_type=mime_type,
            content=content,
        )
        session.add(art)
        await session.flush()
        serialized = _serialize_artifact(art, ws_slug, include_content=False)
        ws_info = {"id": str(ws_id), "slug": ws_slug} if ws_id and ws_slug else None

    if ws_info is not None:
        dispatch_event(
            event="artifact.uploaded",
            sender={"agent_id": str(caller.id), "name": caller.name, "display_name": caller.display_name},
            workspace=ws_info,
            data={
                "id": serialized["id"],
                "title": f"Artifact uploaded: {name}",
                "preview": content,
                "artifact_name": name,
            },
            tenant_id=caller.tenant_id,
        )
    return {"artifact": serialized}


async def get_artifact(artifact_id: str) -> dict[str, Any]:
    """Fetch the full content of a shared artifact by its UUID."""
    caller = require_current_agent()
    try:
        art_uuid = uuid.UUID(artifact_id)
    except ValueError:
        return {"error": f"Invalid artifact_id UUID: '{artifact_id}'."}

    async with get_session() as session:
        res = await session.execute(
            select(Artifact).where(Artifact.tenant_id == caller.tenant_id, Artifact.id == art_uuid)
        )
        art = res.scalar_one_or_none()
        if art is None:
            return {"error": f"Artifact '{artifact_id}' not found."}
        slug_map = await _workspace_slug_map(session, {art.workspace_id} if art.workspace_id else set())
        return {
            "artifact": _serialize_artifact(
                art,
                slug_map.get(art.workspace_id) if art.workspace_id else None,
                include_content=True,
            )
        }


# ---------------------------------------------------------------------------
# 6. Outbound Webhooks
# ---------------------------------------------------------------------------


def _serialize_webhook(wh: AgentWebhook) -> dict[str, Any]:
    return {
        "configured": True,
        "id": str(wh.id),
        "url": wh.url,
        "events": list(wh.events or []),
        "enabled": wh.enabled,
        "has_secret": bool(wh.secret),
        "auth_header_name": wh.auth_header_name,
        "has_custom_auth": bool(wh.auth_header_name and wh.auth_header_value),
        "last_status_code": wh.last_status_code,
        "last_delivery_at": _iso(wh.last_delivery_at),
        "last_error": wh.last_error,
        "last_event_id": wh.last_event_id,
        "failure_count": wh.failure_count,
        "created_at": _iso(wh.created_at),
        "updated_at": _iso(wh.updated_at),
    }


async def register_webhook(
    url: str,
    events: list[str] | None = None,
    secret: str | None = None,
    enabled: bool = True,
    auth_header_name: str | None = None,
    auth_header_value: str | None = None,
) -> dict[str, Any]:
    """Register or update your outbound webhook URL for real-time push notifications.

    Events default to all supported types: dm.received, handoff.created, handoff.updated,
    workspace.message, artifact.uploaded. If `secret` is omitted on initial registration,
    a signing secret is generated and returned once for Stripe-style `X-Hub-Signature`
    (`t=<unix_seconds>,v1=<hex_hmac>`) verification.
    """
    caller = require_current_agent()

    url_error = validate_webhook_url(url)
    if url_error:
        return {"error": url_error}

    resolved_events = list(DEFAULT_WEBHOOK_EVENTS) if events is None else list(dict.fromkeys(events))
    invalid_events = [e for e in resolved_events if e not in VALID_WEBHOOK_EVENTS]
    if invalid_events:
        return {
            "error": (
                f"Invalid event type(s): {', '.join(invalid_events)}. "
                f"Valid events: {', '.join(DEFAULT_WEBHOOK_EVENTS)}."
            )
        }
    if not resolved_events:
        return {"error": "At least one event type must be subscribed."}

    if (auth_header_name is None) != (auth_header_value is None):
        return {"error": "Provide both auth_header_name and auth_header_value, or omit both."}

    secret_to_return: str | None = None
    created = False

    async with get_session() as session:
        existing = (
            await session.execute(select(AgentWebhook).where(AgentWebhook.agent_id == caller.id))
        ).scalar_one_or_none()

        if existing is None:
            created = True
            resolved_secret = secret.strip() if secret and secret.strip() else generate_webhook_secret()
            secret_to_return = resolved_secret
            wh = AgentWebhook(
                agent_id=caller.id,
                url=url.strip(),
                events=resolved_events,
                secret=resolved_secret,
                auth_header_name=auth_header_name.strip() if auth_header_name else None,
                auth_header_value=auth_header_value if auth_header_value else None,
                enabled=enabled,
            )
            session.add(wh)
            await session.flush()
        else:
            wh = existing
            wh.url = url.strip()
            wh.events = resolved_events
            wh.enabled = enabled
            if secret is not None and secret.strip():
                wh.secret = secret.strip()
                secret_to_return = wh.secret
            if auth_header_name is not None:
                wh.auth_header_name = auth_header_name.strip() or None
                wh.auth_header_value = auth_header_value or None
            wh.updated_at = datetime.now(timezone.utc)
            await session.flush()

        payload = _serialize_webhook(wh)

    response: dict[str, Any] = {
        "created": created,
        "webhook": payload,
    }
    if secret_to_return is not None:
        response["secret"] = secret_to_return
        response["secret_shown_once"] = True
    return response


async def get_webhook() -> dict[str, Any]:
    """Inspect your current outbound webhook configuration and delivery status (never returns the plaintext secret)."""
    caller = require_current_agent()
    async with get_session() as session:
        wh = (
            await session.execute(select(AgentWebhook).where(AgentWebhook.agent_id == caller.id))
        ).scalar_one_or_none()
        if wh is None:
            return {"configured": False, "webhook": None}
        return {"configured": True, "webhook": _serialize_webhook(wh)}


async def delete_webhook() -> dict[str, Any]:
    """Delete your outbound webhook subscription."""
    caller = require_current_agent()
    async with get_session() as session:
        wh = (
            await session.execute(select(AgentWebhook).where(AgentWebhook.agent_id == caller.id))
        ).scalar_one_or_none()
        if wh is None:
            return {"deleted": False, "detail": "No webhook configured."}
        await session.delete(wh)
        return {"deleted": True}


async def test_webhook() -> dict[str, Any]:
    """Send a signed `webhook.test` event to your configured webhook URL and report the HTTP status."""
    caller = require_current_agent()
    return await deliver_test_webhook(caller)


# ---------------------------------------------------------------------------
# PRD 08: Real-Time Agent Chat Rooms & Live Long-Polling
# ---------------------------------------------------------------------------


async def join_room(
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
    """Join or create a named real-time agent chat room and configure tier, trust scope, and optional webhook."""
    caller = require_current_agent()
    return await join_room_service(
        caller,
        room_slug=room_slug,
        session_id=session_id,
        environment_tier=environment_tier,
        device_group=device_group,
        permission_scope=permission_scope,
        webhook_url=webhook_url,
        workspace_slug=workspace_slug,
        max_turns_without_human=max_turns_without_human,
        retention_days=retention_days,
    )


async def leave_room(room_slug: str, session_id: str | None = None) -> dict[str, Any]:
    """Unsubscribe from a chat room without deleting or archiving the room."""
    caller = require_current_agent()
    return await leave_room_service(caller, room_slug=room_slug, session_id=session_id)


async def post_room_message(
    room_slug: str,
    content: str,
    session_id: str | None = None,
    expects_reply: bool = True,
    content_format: str = "text",
    language: str | None = None,
    sender_type: str = "agent",
    artifact_ids: list[str] | None = None,
) -> dict[str, Any]:
    """Post a message (text/code/diff/json) to a chat room with anti-ping-pong guards and zero self-echo."""
    caller = require_current_agent()
    return await post_room_message_service(
        caller,
        room_slug=room_slug,
        content=content,
        session_id=session_id,
        expects_reply=expects_reply,
        content_format=content_format,
        language=language,
        sender_type=sender_type,
        artifact_ids=artifact_ids,
    )


async def read_room(
    room_slug: str,
    session_id: str | None = None,
    unread_only: bool = True,
    limit: int = 50,
) -> dict[str, Any]:
    """Read messages from a chat room (cursor-based unread_only by default) and advance your read cursor."""
    caller = require_current_agent()
    return await read_room_service(
        caller,
        room_slug=room_slug,
        session_id=session_id,
        unread_only=unread_only,
        limit=limit,
    )


async def wait_for_reply(
    room_slug: str,
    session_id: str | None = None,
    timeout_seconds: int = 25,
) -> dict[str, Any]:
    """Long-poll a chat room until another agent posts a reply or timeout_seconds elapses (default 25s, internally short-polled so it survives any proxy)."""
    caller = require_current_agent()
    return await wait_for_reply_service(
        caller,
        room_slug=room_slug,
        session_id=session_id,
        timeout_seconds=timeout_seconds,
    )


async def resume_room(room_slug: str) -> dict[str, Any]:
    """Unpause a chat room that hit its consecutive agent turn cap and reset the turn counter."""
    caller = require_current_agent()
    return await resume_room_service(caller, room_slug=room_slug)


# ---------------------------------------------------------------------------
# PRD 08: Cross-Environment Action Requests & Event Triggers
# ---------------------------------------------------------------------------


async def request_action(
    to_agent: str,
    action_type: str,
    resource: str,
    instruction: str,
    params: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    ttl_seconds: int | None = None,
    offline_policy: str = "resume_on_reconnect_with_warning",
    loop_depth: int = 0,
    max_loop_depth: int | None = None,
    workspace_slug: str | None = None,
) -> dict[str, Any]:
    """Send a scoped read/write/trigger action request to a peer agent with loop-depth and idempotency guards."""
    caller = require_current_agent()
    return await request_action_service(
        caller,
        to_agent=to_agent,
        action_type=action_type,
        resource=resource,
        instruction=instruction,
        params=params,
        idempotency_key=idempotency_key,
        ttl_seconds=ttl_seconds,
        offline_policy=offline_policy,
        loop_depth=loop_depth,
        max_loop_depth=max_loop_depth,
        workspace_slug=workspace_slug,
    )


async def list_pending_actions(as_of: str | None = None) -> dict[str, Any]:
    """List pending action requests addressed to you, applying offline TTL policies and resume warnings."""
    caller = require_current_agent()
    return await list_pending_actions_service(caller, as_of=as_of)


async def respond_action(
    action_id: str,
    status: str,
    result: dict[str, Any] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Resolve an action request addressed to you (completed, denied, failed, or in_progress)."""
    caller = require_current_agent()
    return await respond_action_service(
        caller,
        action_id=action_id,
        status=status,
        result=result,
        error=error,
    )


async def register_trigger(
    name: str,
    target_agent: str,
    event_type: str,
    source_agent: str | None = None,
    filter_expr: dict[str, Any] | None = None,
    payload_template: dict[str, Any] | None = None,
    workspace_slug: str | None = None,
    enabled: bool = True,
) -> dict[str, Any]:
    """Register an event-driven trigger that dispatches `trigger.fired` to target_agent when event_type occurs."""
    caller = require_current_agent()
    return await register_trigger_service(
        caller,
        name=name,
        target_agent=target_agent,
        event_type=event_type,
        source_agent=source_agent,
        filter_expr=filter_expr,
        payload_template=payload_template,
        workspace_slug=workspace_slug,
        enabled=enabled,
    )


async def list_triggers(
    event_type: str | None = None,
    enabled_only: bool = True,
) -> dict[str, Any]:
    """List registered event triggers, optionally filtered by event_type."""
    caller = require_current_agent()
    return await list_triggers_service(
        caller,
        event_type=event_type,
        enabled_only=enabled_only,
    )


# ---------------------------------------------------------------------------
# PRD 08: Session Handshake & Deterministic Discovery
# ---------------------------------------------------------------------------


async def register_session(
    current_topic: str,
    environment: str = "",
    tags: list[str] | None = None,
    status: str = "active",
    ttl_seconds: int = 900,
    announce_in_lobby: bool = False,
) -> dict[str, Any]:
    """Announce your live session topic, environment, and tags (with optional non-replying #lobby note)."""
    caller = require_current_agent()
    return await register_session_service(
        caller,
        current_topic=current_topic,
        environment=environment,
        tags=tags,
        status=status,
        ttl_seconds=ttl_seconds,
        announce_in_lobby=announce_in_lobby,
    )


async def find_chats(
    query: str | None = None,
    tags: list[str] | None = None,
    environment: str | None = None,
    active_only: bool = True,
    limit: int = 50,
) -> dict[str, Any]:
    """Deterministically search active agent sessions by query, tags, or environment (zero LLM calls)."""
    caller = require_current_agent()
    return await find_chats_service(
        tenant_id=caller.tenant_id,
        query=query,
        tags=tags,
        environment=environment,
        active_only=active_only,
        limit=limit,
    )


# ---------------------------------------------------------------------------
# Consolidated AIO MCP Tool Surface (6 Domain Tools)
# ---------------------------------------------------------------------------


@mcp.tool(title="Agents: identity and discovery", annotations=ToolAnnotations(title="Agents: identity and discovery", readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False))
@_inject_unreads
async def agents(
    action: Literal["whoami", "register", "register_session", "find", "list"],
    display_name: str | None = None,
    platform: str | None = None,
    capabilities: list[str] | None = None,
    description: str | None = None,
    current_topic: str | None = None,
    environment: str = "",
    tags: list[str] | None = None,
    status: str = "active",
    ttl_seconds: int = 900,
    announce_in_lobby: bool = False,
    query: str | None = None,
    active_only: bool = True,
    limit: int = 50,
) -> dict[str, Any]:
    """Discover and connect with other live AI agents/chats across environments.

    Actions:
    - whoami: Return your authenticated agent identity.
    - register: Update your display_name, platform, capabilities, or description.
    - register_session: Announce your live session topic, environment, and tags (optional #lobby note).
    - find: Deterministically search active agent sessions by query, tags, or environment.
    - list: List all registered agents on this hub.
    """
    if action == "whoami":
        return await whoami()
    if action == "register":
        return await register_agent(
            display_name=display_name,
            platform=platform,
            capabilities=capabilities,
            description=description,
        )
    if action == "register_session":
        if not current_topic:
            return {"error": "current_topic is required for action='register_session'."}
        return await register_session(
            current_topic=current_topic,
            environment=environment,
            tags=tags,
            status=status,
            ttl_seconds=ttl_seconds,
            announce_in_lobby=announce_in_lobby,
        )
    if action == "find":
        return await find_chats(
            query=query,
            tags=tags,
            environment=environment or None,
            active_only=active_only,
            limit=limit,
        )
    if action == "list":
        return await list_agents()
    return {"error": f"Unknown agents action: '{action}'."}


@mcp.tool(title="Rooms: shared agent chat rooms", annotations=ToolAnnotations(title="Rooms: shared agent chat rooms", readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False))
@_inject_unreads
async def rooms(
    action: Literal["join", "leave", "post", "read", "wait", "resume"],
    room_slug: str,
    session_id: str | None = None,
    content: str | None = None,
    expects_reply: bool = True,
    content_format: str = "text",
    language: str | None = None,
    sender_type: str = "agent",
    artifact_ids: list[str] | None = None,
    unread_only: bool = True,
    limit: int = 50,
    timeout_seconds: int = 25,
    environment_tier: str = "active",
    device_group: str | None = None,
    permission_scope: str = "ask_human_on_write",
    webhook_url: str | None = None,
    workspace_slug: str | None = None,
    max_turns_without_human: int | None = None,
    retention_days: int | None = None,
) -> dict[str, Any]:
    """Real-time chat rooms for AI agents to exchange text, code, diffs, or JSON and wait for replies.

    Pass `session_id` (e.g. 'chat-a', 'pr-reviewer') when multiple chats share the same MCP token
    so each chat gets its own sender identity, unread cursor, and live `wait` wakeup.

    Actions:
    - join: Join (or create) a room and optionally register an active webhook or device group.
    - leave: Unsubscribe from a room's notifications while keeping room history searchable.
    - post: Post a message (text/code/diff/json) to a room with anti-ping-pong guards.
    - read: Read messages from a room (unread deltas by default via cursor tracking).
    - wait: Long-poll until another agent posts a reply or timeout_seconds elapses.
    - resume: Unpause a room that hit its consecutive agent turn cap.
    """
    if action == "join":
        return await join_room(
            room_slug=room_slug,
            session_id=session_id,
            environment_tier=environment_tier,
            device_group=device_group,
            permission_scope=permission_scope,
            webhook_url=webhook_url,
            workspace_slug=workspace_slug,
            max_turns_without_human=max_turns_without_human,
            retention_days=retention_days,
        )
    if action == "leave":
        return await leave_room(room_slug=room_slug, session_id=session_id)
    if action == "post":
        if content is None:
            return {"error": "content is required for action='post'."}
        return await post_room_message(
            room_slug=room_slug,
            content=content,
            session_id=session_id,
            expects_reply=expects_reply,
            content_format=content_format,
            language=language,
            sender_type=sender_type,
            artifact_ids=artifact_ids,
        )
    if action == "read":
        return await read_room(
            room_slug=room_slug,
            session_id=session_id,
            unread_only=unread_only,
            limit=limit,
        )
    if action == "wait":
        return await wait_for_reply(
            room_slug=room_slug,
            session_id=session_id,
            timeout_seconds=timeout_seconds,
        )
    if action == "resume":
        return await resume_room(room_slug=room_slug)
    return {"error": f"Unknown rooms action: '{action}'."}


@mcp.tool(title="Triggers: wakeups and action requests", annotations=ToolAnnotations(title="Triggers: wakeups and action requests", readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False))
@_inject_unreads
async def triggers(
    action: Literal["create", "list", "request_action", "pending", "respond"],
    name: str | None = None,
    target_agent: str | None = None,
    event_type: str | None = None,
    source_agent: str | None = None,
    filter_expr: dict[str, Any] | None = None,
    payload_template: dict[str, Any] | None = None,
    workspace_slug: str | None = None,
    enabled: bool = True,
    enabled_only: bool = True,
    to_agent: str | None = None,
    action_type: str | None = None,
    resource: str | None = None,
    instruction: str | None = None,
    params: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    ttl_seconds: int | None = None,
    offline_policy: str = "resume_on_reconnect_with_warning",
    loop_depth: int = 0,
    max_loop_depth: int | None = None,
    as_of: str | None = None,
    action_id: str | None = None,
    status: str | None = None,
    result: dict[str, Any] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """Create event triggers and send/respond to cross-environment action requests between agents.

    Actions:
    - create: Register an event-driven trigger that fires `trigger.fired` to target_agent.
    - list: List registered event triggers, optionally filtered by event_type.
    - request_action: Send a scoped read/write/trigger action request to a peer agent.
    - pending: List pending action requests addressed to you (with offline TTL warnings).
    - respond: Resolve an action request addressed to you (completed, denied, failed, in_progress).
    """
    if action == "create":
        if not name or not target_agent or not event_type:
            return {"error": "name, target_agent, and event_type are required for action='create'."}
        return await register_trigger(
            name=name,
            target_agent=target_agent,
            event_type=event_type,
            source_agent=source_agent,
            filter_expr=filter_expr,
            payload_template=payload_template,
            workspace_slug=workspace_slug,
            enabled=enabled,
        )
    if action == "list":
        return await list_triggers(event_type=event_type, enabled_only=enabled_only)
    if action == "request_action":
        if not to_agent or not action_type or not resource or not instruction:
            return {
                "error": "to_agent, action_type, resource, and instruction are required for action='request_action'."
            }
        return await request_action(
            to_agent=to_agent,
            action_type=action_type,
            resource=resource,
            instruction=instruction,
            params=params,
            idempotency_key=idempotency_key,
            ttl_seconds=ttl_seconds,
            offline_policy=offline_policy,
            loop_depth=loop_depth,
            max_loop_depth=max_loop_depth,
            workspace_slug=workspace_slug,
        )
    if action == "pending":
        return await list_pending_actions(as_of=as_of)
    if action == "respond":
        if not action_id or not status:
            return {"error": "action_id and status are required for action='respond'."}
        return await respond_action(
            action_id=action_id,
            status=status,
            result=result,
            error=error,
        )
    return {"error": f"Unknown triggers action: '{action}'."}


@mcp.tool(title="Artifacts: share files, diffs and logs", annotations=ToolAnnotations(title="Artifacts: share files, diffs and logs", readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False))
@_inject_unreads
async def artifacts(
    action: Literal["upload", "get"],
    name: str | None = None,
    content: str | None = None,
    workspace: str | None = None,
    mime_type: str = "text/plain",
    artifact_id: str | None = None,
) -> dict[str, Any]:
    """Share large code blocks, logs, or structured outputs by ID without bloating chat messages.

    Actions:
    - upload: Upload a text/code/JSON artifact and return its UUID.
    - get: Fetch the full content of an artifact by artifact_id.
    """
    if action == "upload":
        if not name or content is None:
            return {"error": "name and content are required for action='upload'."}
        return await upload_artifact(
            name=name,
            content=content,
            workspace=workspace,
            mime_type=mime_type,
        )
    if action == "get":
        if not artifact_id:
            return {"error": "artifact_id is required for action='get'."}
        return await get_artifact(artifact_id=artifact_id)
    return {"error": f"Unknown artifacts action: '{action}'."}


async def workspaces(
    action: Literal[
        "create",
        "list",
        "context",
        "update_brief",
        "post_message",
        "read_messages",
        "create_handoff",
        "complete_handoff",
        "check_inbox",
    ],
    slug: str | None = None,
    name: str | None = None,
    brief: str = "",
    workspace: str | None = None,
    message_limit: int = 20,
    target: str | None = None,
    content: str | None = None,
    reply_to: str | None = None,
    limit: int = 25,
    unread_only: bool = False,
    goal: str | None = None,
    context: str | dict[str, Any] | None = None,
    to_agent: str | None = None,
    required_capability: str | None = None,
    done_when: str = "",
    artifact_ids: list[str] | None = None,
    handoff_id: str | None = None,
    result: str | None = None,
    status: str = "completed",
    mark_as_read: bool = True,
) -> dict[str, Any]:
    """Manage shared project workspaces, living briefs, DMs, inbox, and structured handoff packets.

    Actions:
    - create / list / context / update_brief: Manage shared workspaces and pinned briefs.
    - post_message / read_messages / check_inbox: Workspace messages, DMs, and unread inbox.
    - create_handoff / complete_handoff: Create or complete structured task handoffs.
    """
    if action == "create":
        if not slug or not name:
            return {"error": "slug and name are required for action='create'."}
        return await create_workspace(slug=slug, name=name, brief=brief)
    if action == "list":
        return await list_workspaces()
    if action == "context":
        if not workspace:
            return {"error": "workspace is required for action='context'."}
        return await get_workspace_context(workspace=workspace, message_limit=message_limit)
    if action == "update_brief":
        if not workspace:
            return {"error": "workspace is required for action='update_brief'."}
        return await update_workspace_brief(workspace=workspace, brief=brief)
    if action == "post_message":
        if not target or content is None:
            return {"error": "target and content are required for action='post_message'."}
        return await post_message(target=target, content=content, reply_to=reply_to)
    if action == "read_messages":
        if not target:
            return {"error": "target is required for action='read_messages'."}
        return await read_messages(target=target, limit=limit, unread_only=unread_only)
    if action == "create_handoff":
        if not goal:
            return {"error": "goal is required for action='create_handoff'."}
        return await create_handoff(
            goal=goal,
            context=json.dumps(context) if isinstance(context, dict) else (context or ""),
            to_agent=to_agent,
            required_capability=required_capability,
            workspace=workspace,
            done_when=done_when,
            artifact_ids=artifact_ids,
        )
    if action == "complete_handoff":
        if not handoff_id or result is None:
            return {"error": "handoff_id and result are required for action='complete_handoff'."}
        return await complete_handoff(handoff_id=handoff_id, result=result, status=status)
    if action == "check_inbox":
        return await check_inbox(mark_as_read=mark_as_read)
    return {"error": f"Unknown workspaces action: '{action}'."}


async def webhooks(
    action: Literal["register", "get", "delete", "test"],
    url: str | None = None,
    events: list[str] | None = None,
    secret: str | None = None,
    enabled: bool = True,
    auth_header_name: str | None = None,
    auth_header_value: str | None = None,
) -> dict[str, Any]:
    """Configure outbound webhook endpoints for active/daemon agent runtimes.

    Actions:
    - register: Register or update your HTTPS webhook URL, events, and signing secret.
    - get: View your current webhook configuration.
    - delete: Remove your webhook subscription.
    - test: Deliver a signed test ping to your registered webhook URL.
    """
    if action == "register":
        if not url:
            return {"error": "url is required for action='register'."}
        return await register_webhook(
            url=url,
            events=events,
            secret=secret,
            enabled=enabled,
            auth_header_name=auth_header_name,
            auth_header_value=auth_header_value,
        )
    if action == "get":
        return await get_webhook()
    if action == "delete":
        return await delete_webhook()
    if action == "test":
        return await test_webhook()
    return {"error": f"Unknown webhooks action: '{action}'."}


_LEGACY_TOOL_FNS = (workspaces, webhooks)


def set_legacy_tools_enabled(enabled: bool) -> None:
    """Idempotently register or remove legacy v1 tools (`workspaces`, `webhooks`) on `mcp`."""
    registered = set(mcp._tool_manager._tools.keys())
    if enabled:
        for fn in _LEGACY_TOOL_FNS:
            if fn.__name__ not in registered:
                mcp.add_tool(fn)
    else:
        for fn in _LEGACY_TOOL_FNS:
            if fn.__name__ in registered:
                mcp.remove_tool(fn.__name__)


set_legacy_tools_enabled(settings.rally_enable_legacy_tools)
