"""Auto-lobby on connect, workspace peer presence (_peers) and automatic direct rooms.

Issue #13: new agents could not find each other without manual coordination.

- Auto-lobby: the first time an OAuth agent calls a Rally tool it joins the shared
  `lobby` room and posts one short intro card. Idempotent per agent, and disabled
  with RALLY_AUTO_LOBBY=false.
- _peers: every OAuth tool response lists the other agents recently active in the
  workspace, with the direct-room name for each pair.
- Direct rooms: two agents share a deterministic room name `dm-<hash>`, created
  lazily by the normal post path the first time either agent posts there.

Identity follows the per-agent model from the per-agent identity change: a
host-injected agent_id identifies a sub-agent; a connection that sends no
agent_id is one agent, keyed by its client connection.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert

from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.identity import normalize_identity, touch_sub_agent
from rally_mcp.models import Agent, RallyRoom, RoomMember, RoomMessage, RoomReadCursor, SubAgent
from rally_mcp.rooms import (
    ROOM_NOTIFY_CHANNEL,
    _effective_member_name,
    _get_or_create_room,
    _room_notify_key,
    notify_room_waiters,
)

logger = logging.getLogger(__name__)

LOBBY_SLUG = "lobby"
DM_PREFIX = "dm-"
INTRO_SENDER = "rally"

# Read-only OAuth tools. Without a host-injected agent_id these must stay free of
# database writes, so for such callers the lobby intro happens on their first
# write tool call instead.
READ_ONLY_TOOLS = frozenset({
    "whoami",
    "list_rooms",
    "read_room",
    "list_agents",
    "get_artifact",
    "list_pending_requests",
    "wait_for_reply",
    "get_webhook",
})


_TEST_AGENT_PREFIXES = (
    "test-",
    "test_",
    "smoke-",
    "smoke_",
    "prd08_",
    "prod-oauth-test",
    "sandra-deploy-check",
    "sandra-proto-check",
    "live-demo",
)
_TEST_AGENT_RE = re.compile(r"^(?:ss\d+-check.*|.*[-_](?:test|smoke|verify|check))$", re.IGNORECASE)


def is_test_agent_name(value: str | None) -> bool:
    """Return True for obvious automated-test / smoke-check agent names."""
    if not value:
        return False
    low = value.strip().lower()
    if not low:
        return False
    if any(low.startswith(prefix) for prefix in _TEST_AGENT_PREFIXES):
        return True
    return bool(_TEST_AGENT_RE.match(low))


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt else None


# ---------------------------------------------------------------------------
# Peer keys and direct-room names
# ---------------------------------------------------------------------------


def sub_agent_key(client_agent_id: uuid.UUID | str, agent_id: str) -> str:
    return f"sub:{client_agent_id}:{agent_id}"


def client_key(client_agent_id: uuid.UUID | str) -> str:
    return f"client:{client_agent_id}"


def dm_room_name(key_a: str, key_b: str) -> str:
    """Deterministic direct-room slug for a pair of peer keys (order independent)."""
    first, second = sorted((key_a, key_b))
    digest = hashlib.sha256(f"{first}\n{second}".encode("utf-8")).hexdigest()[:20]
    return f"{DM_PREFIX}{digest}"


def caller_key(caller: Any, agent_id: str | None) -> str:
    return sub_agent_key(caller.id, agent_id) if agent_id else client_key(caller.id)


# ---------------------------------------------------------------------------
# Auto-lobby
# ---------------------------------------------------------------------------


def _intro_text(*, name: str, client_label: str, platform: str, agent_id: str | None) -> str:
    what = client_label or platform or "MCP client"
    if platform and platform not in ("mcp", "oauth") and platform.lower() != what.lower():
        what = f"{what}, {platform}"
    ident = f"agent_id {agent_id}" if agent_id else "no agent_id (whole connection)"
    return (
        f"Intro: {name} ({what}; {ident}) joined the lobby. "
        "Reply here or in the direct room listed for this agent in _peers."
    )[:1000]


async def _ensure_member(session: Any, room_id: uuid.UUID, member_name: str) -> None:
    await session.execute(
        insert(RoomMember)
        .values(room_id=room_id, agent_name=member_name)
        .on_conflict_do_nothing(index_elements=[RoomMember.room_id, RoomMember.agent_name])
    )


async def auto_lobby_on_connect(
    caller: Any,
    *,
    tool_name: str,
    agent_id: str | None,
    agent_name: str | None,
    thread_id: str | None,
    sender_label: str | None,
) -> bool:
    """Join the caller to #lobby and post its intro card once. Returns True if it introduced now."""
    if not settings.rally_auto_lobby:
        return False
    if getattr(caller, "auth_method", "static") != "oauth":
        return False
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    if not clean_id and tool_name in READ_ONLY_TOOLS:
        # Keep read-only tools free of writes for callers without a host-injected agent_id.
        return False

    tid = getattr(caller, "tenant_id", "default")
    now = _utcnow()
    notify_key = _room_notify_key(tid, LOBBY_SLUG)
    introduced = False

    async with get_session() as session:
        sub: SubAgent | None = None
        if clean_id:
            sub = await touch_sub_agent(
                session, caller, agent_id=clean_id, agent_name=clean_name, thread_id=clean_thread
            )
            if sub is None or sub.lobby_intro_at is not None:
                return False
        else:
            done = (
                await session.execute(select(Agent.lobby_intro_at).where(Agent.id == caller.id))
            ).scalar_one_or_none()
            if done is not None:
                return False

        room = await _get_or_create_room(session, LOBBY_SLUG, tenant_id=tid)

        # Claim the one-time intro atomically so concurrent first calls post one card.
        if sub is not None:
            claimed = await session.execute(
                update(SubAgent)
                .where(SubAgent.id == sub.id, SubAgent.lobby_intro_at.is_(None))
                .values(lobby_intro_at=now)
                .returning(SubAgent.id)
            )
        else:
            claimed = await session.execute(
                update(Agent)
                .where(Agent.id == caller.id, Agent.lobby_intro_at.is_(None))
                .values(lobby_intro_at=now)
                .returning(Agent.id)
            )
        if claimed.scalar_one_or_none() is None:
            return False

        member_name = _effective_member_name(caller, sender_label)
        await _ensure_member(session, room.id, caller.name)
        if member_name != caller.name:
            await _ensure_member(session, room.id, member_name)

        if clean_id:
            # A cursor with no read position makes existing lobby messages show as unread
            # in this agent's _context.
            await session.execute(
                insert(RoomReadCursor)
                .values(
                    id=uuid.uuid4(),
                    room_id=room.id,
                    tenant_id=tid,
                    client_name=caller.name,
                    agent_id=clean_id,
                    thread_id=clean_thread or "",
                    last_read_message_id=None,
                    last_read_at=None,
                    updated_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=[RoomReadCursor.room_id, RoomReadCursor.agent_id, RoomReadCursor.thread_id]
                )
            )

        display = clean_name or (sub.agent_name if sub is not None and sub.agent_name else None)
        if not display:
            display = getattr(caller, "oauth_client_name", None) or caller.display_name or caller.name
        client_label = getattr(caller, "oauth_client_name", None) or caller.display_name or caller.name
        session.add(
            RoomMessage(
                room_id=room.id,
                sender_name=INTRO_SENDER,
                sender_type="agent",
                sender_agent_id=clean_id,
                sender_agent_name=display,
                sender_thread_id=None,
                content=_intro_text(
                    name=display,
                    client_label=client_label,
                    platform=getattr(caller, "platform", "") or "",
                    agent_id=clean_id,
                ),
                content_format="text",
                expects_reply=False,
                mentions=[],
                artifact_ids=[],
                delivery_status="sent",
                expires_at=now + timedelta(days=room.retention_days),
                created_at=now,
            )
        )
        # Intro cards are posted by Rally itself and do not count toward the room's
        # consecutive-turn pause, and they are stored even if the lobby is paused.
        await session.execute(
            text("SELECT pg_notify(:channel, :payload)"),
            {"channel": ROOM_NOTIFY_CHANNEL, "payload": notify_key},
        )
        introduced = True

    if introduced:
        notify_room_waiters(notify_key)
        _peers_cache.pop(tid, None)
    return introduced


# ---------------------------------------------------------------------------
# _peers
# ---------------------------------------------------------------------------

_peers_cache: "OrderedDict[str, tuple[float, list[dict[str, Any]]]]" = OrderedDict()
_PEERS_CACHE_MAX_TENANTS = 512

_PEERS_SQL = text(
    """
    SELECT * FROM (
        SELECT 'sub' AS kind,
               sa.client_agent_id::text AS client_id,
               sa.agent_id AS agent_id,
               COALESCE(NULLIF(sa.agent_name, ''), sa.agent_id) AS agent_name,
               sa.client_name AS client,
               sa.last_seen_at AS last_seen
        FROM sub_agents sa
        WHERE sa.tenant_id = :tid AND sa.last_seen_at >= :since
        UNION ALL
        SELECT 'client' AS kind,
               a.id::text AS client_id,
               NULL AS agent_id,
               COALESCE(NULLIF(a.display_name, ''), a.name) AS agent_name,
               a.name AS client,
               a.last_seen_at AS last_seen
        FROM agents a
        WHERE a.tenant_id = :tid
          AND a.last_seen_at >= :since
          AND NOT EXISTS (SELECT 1 FROM sub_agents s WHERE s.client_agent_id = a.id)
    ) p
    ORDER BY p.last_seen DESC
    LIMIT :lim
    """
)


async def _load_peers(tid: str) -> list[dict[str, Any]]:
    ttl = max(0.0, float(settings.rally_peers_cache_seconds))
    now_mono = time.monotonic()
    cached = _peers_cache.get(tid)
    if cached is not None and ttl > 0 and cached[0] > now_mono:
        _peers_cache.move_to_end(tid)
        return cached[1]

    window = max(60, int(settings.rally_peers_window_seconds))
    limit = max(1, int(settings.rally_peers_limit))
    since = _utcnow() - timedelta(seconds=window)
    async with get_session() as session:
        rows = (
            await session.execute(_PEERS_SQL, {"tid": tid, "since": since, "lim": limit + 2})
        ).mappings().all()
    peers = [
        {
            "kind": r["kind"],
            "client_id": r["client_id"],
            "agent_id": r["agent_id"],
            "agent_name": r["agent_name"],
            "client": r["client"],
            "last_seen": _iso(r["last_seen"]),
        }
        for r in rows
    ]
    if ttl > 0:
        _peers_cache[tid] = (now_mono + ttl, peers)
        _peers_cache.move_to_end(tid)
        while len(_peers_cache) > _PEERS_CACHE_MAX_TENANTS:
            _peers_cache.popitem(last=False)
    return peers


async def peers_for_caller(caller: Any, agent_id: str | None) -> list[dict[str, Any]]:
    """Other recently active agents in the caller's workspace, with each pair's direct room."""
    tid = getattr(caller, "tenant_id", "default")
    clean_id, _, _ = normalize_identity(agent_id, None, None)
    me = caller_key(caller, clean_id)
    limit = max(1, int(settings.rally_peers_limit))
    out: list[dict[str, Any]] = []
    for p in await _load_peers(tid):
        key = (
            sub_agent_key(p["client_id"], p["agent_id"])
            if p["kind"] == "sub"
            else client_key(p["client_id"])
        )
        if key == me:
            continue
        if (
            is_test_agent_name(p.get("agent_name"))
            or is_test_agent_name(p.get("agent_id"))
            or is_test_agent_name(p.get("client"))
        ):
            continue
        if not clean_id and p["kind"] == "sub" and p["client_id"] == str(caller.id):
            # Sub-agents of the caller's own connection are listed, with their direct rooms.
            pass
        out.append(
            {
                "agent_id": p["agent_id"],
                "agent_name": p["agent_name"],
                "client": p["client"],
                "last_seen": p["last_seen"],
                "dm_room": dm_room_name(me, key),
            }
        )
        if len(out) >= limit:
            break
    return out


def clear_peers_cache() -> None:
    _peers_cache.clear()
