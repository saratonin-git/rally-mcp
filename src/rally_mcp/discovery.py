"""Session handshake announcements and deterministic PostgreSQL chat discovery."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, or_, select

from rally_mcp.db import get_session
from rally_mcp.debug_mirror import mirror_debug_event
from rally_mcp.models import Agent, AgentSession
from rally_mcp.rooms import post_room_message_service

VALID_SESSION_STATUSES = {"active", "idle", "offline"}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _serialize_session(row: AgentSession) -> dict[str, Any]:
    return {
        "id": str(row.id),
        "agent_name": row.agent_name,
        "current_topic": row.current_topic,
        "environment": row.environment,
        "tags": list(row.tags or []),
        "status": row.status,
        "ttl_seconds": row.ttl_seconds,
        "expires_at": _iso(row.expires_at),
        "updated_at": _iso(row.updated_at),
        "created_at": _iso(row.created_at),
    }


async def register_session_service(
    agent: Agent,
    *,
    current_topic: str,
    environment: str = "",
    tags: list[str] | None = None,
    status: str = "active",
    ttl_seconds: int = 900,
    announce_in_lobby: bool = False,
) -> dict[str, Any]:
    if status not in VALID_SESSION_STATUSES:
        return {
            "error": (
                f"Invalid status '{status}'. Must be one of {sorted(VALID_SESSION_STATUSES)}."
            )
        }

    effective_ttl = max(30, min(int(ttl_seconds), 86400))
    normalized_tags = sorted({t.strip().lower() for t in (tags or []) if t and t.strip()})
    now = _utcnow()
    expires_at = now + timedelta(seconds=effective_ttl)

    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        row = (
            await session.execute(
                select(AgentSession).where(
                    AgentSession.tenant_id == tid,
                    AgentSession.agent_name == agent.name,
                )
            )
        ).scalar_one_or_none()

        if row is None:
            row = AgentSession(
                tenant_id=tid,
                agent_name=agent.name,
                current_topic=current_topic.strip(),
                environment=environment.strip(),
                tags=normalized_tags,
                status=status,
                ttl_seconds=effective_ttl,
                expires_at=expires_at,
                created_at=now,
                updated_at=now,
            )
            session.add(row)
            await session.flush()
        else:
            row.current_topic = current_topic.strip()
            row.environment = environment.strip()
            row.tags = normalized_tags
            row.status = status
            row.ttl_seconds = effective_ttl
            row.expires_at = expires_at
            row.updated_at = now

        data = _serialize_session(row)

    if announce_in_lobby:
        tag_str = f" [{', '.join(normalized_tags)}]" if normalized_tags else ""
        env_str = f" ({environment.strip()})" if environment.strip() else ""
        await post_room_message_service(
            agent,
            room_slug="lobby",
            content=f"Session online{env_str}: {current_topic.strip()}{tag_str}",
            expects_reply=False,
        )

    mirror_debug_event(
        "session.registered",
        f"{agent.name} ({environment or 'unknown'}): {current_topic[:100]}",
        {"status": status, "tags": ",".join(normalized_tags) if normalized_tags else None},
    )

    return {**data, "registered": True, "session": data}


async def find_chats_service(
    *,
    tenant_id: str = "default",
    query: str | None = None,
    tags: list[str] | None = None,
    environment: str | None = None,
    active_only: bool = True,
    limit: int = 50,
) -> dict[str, Any]:
    """Deterministic PostgreSQL search over registered agent sessions (zero LLM calls)."""
    now = _utcnow()
    clamped_limit = max(1, min(int(limit), 200))

    conditions = [AgentSession.tenant_id == (tenant_id or "default")]
    if active_only:
        conditions.append(AgentSession.expires_at > now)
        conditions.append(AgentSession.status != "offline")

    if environment and environment.strip():
        conditions.append(AgentSession.environment.ilike(environment.strip()))

    if tags:
        normalized_tags = [t.strip().lower() for t in tags if t and t.strip()]
        if normalized_tags:
            conditions.append(AgentSession.tags.contains(normalized_tags))

    if query and query.strip():
        q = query.strip()
        pattern = f"%{q}%"
        fts_match = func.to_tsvector(
            "english",
            func.coalesce(AgentSession.current_topic, "") + " " + func.coalesce(AgentSession.agent_name, ""),
        ).op("@@")(func.plainto_tsquery("english", q))
        conditions.append(
            or_(
                AgentSession.current_topic.ilike(pattern),
                AgentSession.agent_name.ilike(pattern),
                AgentSession.environment.ilike(pattern),
                fts_match,
            )
        )

    async with get_session() as session:
        rows = (
            await session.execute(
                select(AgentSession)
                .where(*conditions)
                .order_by(AgentSession.updated_at.desc())
                .limit(clamped_limit)
            )
        ).scalars().all()
        sessions = [_serialize_session(r) for r in rows]

    return {
        "sessions": sessions,
        "count": len(sessions),
        "query": query,
        "tags": tags,
        "environment": environment,
        "active_only": active_only,
    }
