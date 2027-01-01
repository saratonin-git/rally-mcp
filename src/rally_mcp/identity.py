"""Per-agent identity helpers for multi-agent host platforms sharing one Rally connection."""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Annotated, Any

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from rally_mcp.models import Agent, RoomReadCursor, SubAgent

AGENT_ID_DESCRIPTION = (
    "Optional stable sub-agent ID (<=128 chars, [A-Za-z0-9_.:-]), such as an assistant UUID, "
    "injected by the host platform when multiple agents share one Rally connection. "
    "Models should not invent or guess this value; leave it omitted unless the host platform supplies it."
)
AGENT_NAME_DESCRIPTION = (
    "Optional human-readable sub-agent name (<=80 chars), such as a persona name, "
    "injected by the host platform. Models should not invent or guess this value; "
    "leave it omitted unless the host platform supplies it."
)
THREAD_ID_DESCRIPTION = (
    "Optional chat or thread ID (<=128 chars, [A-Za-z0-9_.:-]) injected by the host platform "
    "for per-thread unread cursors and webhook routing. Models should not invent or guess this value; "
    "leave it omitted unless the host platform supplies it."
)

AgentIdParam = Annotated[str | None, Field(description=AGENT_ID_DESCRIPTION)]
AgentNameParam = Annotated[str | None, Field(description=AGENT_NAME_DESCRIPTION)]
ThreadIdParam = Annotated[str | None, Field(description=THREAD_ID_DESCRIPTION)]

_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]+$")
MAX_ID_LEN = 128
MAX_NAME_LEN = 80
MAX_TRACKED_THREADS = 50


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def normalize_identity(
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> tuple[str | None, str | None, str | None]:
    """Validate and normalize optional host-injected identity fields.

    Raises ToolError if a supplied value violates length or character-set constraints.
    """
    clean_id: str | None = None
    if agent_id is not None:
        raw_id = agent_id.strip()
        if raw_id:
            if len(raw_id) > MAX_ID_LEN or not _ID_RE.match(raw_id):
                raise ToolError(
                    f"Invalid agent_id: must be <= {MAX_ID_LEN} characters matching [A-Za-z0-9_.:-]."
                )
            clean_id = raw_id

    clean_name: str | None = None
    if agent_name is not None:
        raw_name = agent_name.strip()
        if raw_name:
            if len(raw_name) > MAX_NAME_LEN:
                raise ToolError(f"Invalid agent_name: must be <= {MAX_NAME_LEN} characters.")
            clean_name = raw_name

    clean_thread: str | None = None
    if thread_id is not None:
        raw_thread = thread_id.strip()
        if raw_thread:
            if len(raw_thread) > MAX_ID_LEN or not _ID_RE.match(raw_thread):
                raise ToolError(
                    f"Invalid thread_id: must be <= {MAX_ID_LEN} characters matching [A-Za-z0-9_.:-]."
                )
            clean_thread = raw_thread

    return clean_id, clean_name, clean_thread


async def touch_sub_agent(
    session: Any,
    caller: Agent,
    *,
    agent_id: str | None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> SubAgent | None:
    """Upsert a SubAgent row for (caller, agent_id) inside caller's tenant."""
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    if not clean_id:
        return None

    now = _utcnow()
    tid = getattr(caller, "tenant_id", "default")

    await session.execute(
        insert(SubAgent)
        .values(
            id=uuid.uuid4(),
            tenant_id=tid,
            client_agent_id=caller.id,
            client_name=caller.name,
            agent_id=clean_id,
            agent_name=clean_name or "",
            threads=[clean_thread] if clean_thread else [],
            last_seen_at=now,
            created_at=now,
        )
        .on_conflict_do_nothing(index_elements=[SubAgent.client_agent_id, SubAgent.agent_id])
    )
    sub = (
        await session.execute(
            select(SubAgent)
            .where(
                SubAgent.tenant_id == tid,
                SubAgent.client_agent_id == caller.id,
                SubAgent.agent_id == clean_id,
            )
            .with_for_update()
        )
    ).scalar_one()

    sub.client_name = caller.name
    if clean_name:
        sub.agent_name = clean_name
    if clean_thread:
        existing_threads = [t for t in (sub.threads or []) if t != clean_thread]
        sub.threads = [clean_thread, *existing_threads][:MAX_TRACKED_THREADS]
    sub.last_seen_at = now
    await session.flush()
    return sub


async def resolve_target_agent(
    session: Any,
    *,
    tenant_id: str,
    to_agent: str,
) -> dict[str, Any] | None:
    """Resolve an action target within tenant_id by Agent.name, SubAgent.agent_id, or 'client/agent_name'."""
    raw = (to_agent or "").strip()
    if not raw:
        return None

    # 1. Exact connection-level Agent.name (backwards compatible)
    agent = (
        await session.execute(
            select(Agent).where(Agent.tenant_id == tenant_id, Agent.name == raw)
        )
    ).scalar_one_or_none()
    if agent is not None:
        return {
            "client_name": agent.name,
            "agent_id": None,
            "agent_name": agent.display_name,
            "thread_id": None,
        }

    # 2. Exact SubAgent.agent_id within tenant_id
    sub = (
        await session.execute(
            select(SubAgent)
            .where(SubAgent.tenant_id == tenant_id, SubAgent.agent_id == raw)
            .order_by(SubAgent.last_seen_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if sub is not None:
        threads = list(sub.threads or [])
        return {
            "client_name": sub.client_name,
            "agent_id": sub.agent_id,
            "agent_name": sub.agent_name or sub.agent_id,
            "thread_id": threads[0] if threads else None,
        }

    # 3. 'client/agent_name' (or 'client/agent_id') within tenant_id
    if "/" in raw:
        client_part, name_part = raw.split("/", 1)
        client_part = client_part.strip()
        name_part = name_part.strip()
        if client_part and name_part:
            sub = (
                await session.execute(
                    select(SubAgent)
                    .where(
                        SubAgent.tenant_id == tenant_id,
                        func.lower(SubAgent.client_name) == client_part.lower(),
                        (
                            (func.lower(SubAgent.agent_name) == name_part.lower())
                            | (SubAgent.agent_id == name_part)
                        ),
                    )
                    .order_by(SubAgent.last_seen_at.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            if sub is not None:
                threads = list(sub.threads or [])
                return {
                    "client_name": sub.client_name,
                    "agent_id": sub.agent_id,
                    "agent_name": sub.agent_name or sub.agent_id,
                    "thread_id": threads[0] if threads else None,
                }

    return None


async def get_read_cursor(
    session: Any,
    *,
    tenant_id: str,
    room_id: uuid.UUID,
    agent_id: str,
    thread_id: str | None = None,
) -> RoomReadCursor | None:
    """Fetch the read cursor for (tenant_id, room_id, agent_id, thread_id or '')."""
    key_thread = (thread_id or "").strip()[:MAX_ID_LEN]
    return (
        await session.execute(
            select(RoomReadCursor).where(
                RoomReadCursor.tenant_id == tenant_id,
                RoomReadCursor.room_id == room_id,
                RoomReadCursor.agent_id == agent_id,
                RoomReadCursor.thread_id == key_thread,
            )
        )
    ).scalar_one_or_none()


async def advance_read_cursor(
    session: Any,
    *,
    room_id: uuid.UUID,
    tenant_id: str,
    client_name: str,
    agent_id: str,
    thread_id: str | None,
    message_id: uuid.UUID,
    message_created_at: datetime,
) -> RoomReadCursor:
    """Create or advance the read cursor for (room_id, agent_id, thread_id or '')."""
    key_thread = (thread_id or "").strip()[:MAX_ID_LEN]
    now = _utcnow()

    await session.execute(
        insert(RoomReadCursor)
        .values(
            id=uuid.uuid4(),
            room_id=room_id,
            tenant_id=tenant_id,
            client_name=client_name,
            agent_id=agent_id,
            thread_id=key_thread,
            last_read_message_id=message_id,
            last_read_at=message_created_at,
            updated_at=now,
        )
        .on_conflict_do_nothing(
            index_elements=[RoomReadCursor.room_id, RoomReadCursor.agent_id, RoomReadCursor.thread_id]
        )
    )
    cursor = (
        await session.execute(
            select(RoomReadCursor)
            .where(
                RoomReadCursor.tenant_id == tenant_id,
                RoomReadCursor.room_id == room_id,
                RoomReadCursor.agent_id == agent_id,
                RoomReadCursor.thread_id == key_thread,
            )
            .with_for_update()
        )
    ).scalar_one()

    if (
        cursor.last_read_at is None
        or message_created_at > cursor.last_read_at
        or (
            message_created_at == cursor.last_read_at
            and (cursor.last_read_message_id is None or message_id > cursor.last_read_message_id)
        )
    ):
        cursor.last_read_message_id = message_id
        cursor.last_read_at = message_created_at
        cursor.updated_at = now
    await session.flush()
    return cursor
