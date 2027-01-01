"""Async PostgreSQL engine, session factory, and schema initialization."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from rally_mcp.config import settings


class Base(DeclarativeBase):
    """Base class for all SQLAlchemy ORM models."""


_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            settings.database_url,
            pool_pre_ping=True,
            future=True,
        )
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind=get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
    return _session_factory


@asynccontextmanager
async def get_session() -> AsyncIterator[AsyncSession]:
    factory = get_session_factory()
    async with factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


_TENANT_TABLES: tuple[str, ...] = (
    "agents",
    "workspaces",
    "messages",
    "handoffs",
    "artifacts",
    "rally_rooms",
    "agent_sessions",
    "agent_triggers",
    "action_requests",
)

_LEGACY_UNIQUE_CONSTRAINTS: tuple[tuple[str, str], ...] = (
    ("agents", "agents_name_key"),
    ("workspaces", "workspaces_slug_key"),
    ("rally_rooms", "rally_rooms_slug_key"),
    ("agent_sessions", "agent_sessions_agent_name_key"),
)

_LEGACY_UNIQUE_INDEXES: tuple[str, ...] = (
    "ix_agents_name",
    "ix_workspaces_slug",
    "ix_rally_rooms_slug",
    "ix_agent_sessions_agent_name",
)

_COMPOSITE_UNIQUE_INDEXES: tuple[tuple[str, str, str], ...] = (
    ("uq_agents_tenant_name", "agents", "tenant_id, name"),
    ("uq_workspaces_tenant_slug", "workspaces", "tenant_id, slug"),
    ("uq_rally_rooms_tenant_slug", "rally_rooms", "tenant_id, slug"),
    ("uq_agent_sessions_tenant_agent", "agent_sessions", "tenant_id, agent_name"),
)


_ADDITIVE_UPGRADES: tuple[str, ...] = (
    "ALTER TABLE oauth_tokens ADD COLUMN IF NOT EXISTS family_id UUID",
    "CREATE INDEX IF NOT EXISTS ix_oauth_tokens_family_id ON oauth_tokens (family_id)",
    "ALTER TABLE oauth_clients ADD COLUMN IF NOT EXISTS registration_ip VARCHAR(64)",
    "ALTER TABLE room_messages ADD COLUMN IF NOT EXISTS sender_agent_id VARCHAR(128)",
    "ALTER TABLE room_messages ADD COLUMN IF NOT EXISTS sender_agent_name VARCHAR(80)",
    "ALTER TABLE room_messages ADD COLUMN IF NOT EXISTS sender_thread_id VARCHAR(128)",
    "CREATE INDEX IF NOT EXISTS ix_room_messages_sender_agent_id ON room_messages (sender_agent_id)",
    "ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS from_agent_id VARCHAR(128)",
    "ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS from_agent_name VARCHAR(80)",
    "ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS from_thread_id VARCHAR(128)",
    "ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS to_agent_id VARCHAR(128)",
    "ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS to_thread_id VARCHAR(128)",
    "CREATE INDEX IF NOT EXISTS ix_action_requests_from_agent_id ON action_requests (from_agent_id)",
    "CREATE INDEX IF NOT EXISTS ix_action_requests_to_agent_id ON action_requests (to_agent_id)",
    "ALTER TABLE agents ADD COLUMN IF NOT EXISTS lobby_intro_at TIMESTAMPTZ",
    "ALTER TABLE sub_agents ADD COLUMN IF NOT EXISTS lobby_intro_at TIMESTAMPTZ",
    "CREATE INDEX IF NOT EXISTS ix_sub_agents_tenant_last_seen ON sub_agents (tenant_id, last_seen_at DESC)",
    "CREATE INDEX IF NOT EXISTS ix_agents_tenant_last_seen ON agents (tenant_id, last_seen_at DESC)",
    "ALTER TABLE rally_rooms ADD COLUMN IF NOT EXISTS archived_at TIMESTAMPTZ",
    "CREATE INDEX IF NOT EXISTS ix_rally_rooms_tenant_archived ON rally_rooms (tenant_id, archived_at)",
)


async def init_db() -> None:
    """Create all tables if they do not exist yet, and idempotently apply tenant_id upgrades."""
    # Import models so they register with Base.metadata
    import rally_mcp.models  # noqa: F401

    engine = get_engine()
    async with engine.begin() as conn:
        # Serialize concurrent startups (e.g. rolling updates) so create_all cannot race.
        await conn.execute(text("SELECT pg_advisory_xact_lock(72616701)"))
        await conn.run_sync(Base.metadata.create_all)
        for statement in _ADDITIVE_UPGRADES:
            await conn.execute(text(statement))
        for table in _TENANT_TABLES:
            await conn.execute(
                text(
                    f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "
                    "tenant_id VARCHAR(100) NOT NULL DEFAULT 'default'"
                )
            )
            await conn.execute(
                text(f"CREATE INDEX IF NOT EXISTS ix_{table}_tenant_id ON {table} (tenant_id)")
            )
        for table, constraint in _LEGACY_UNIQUE_CONSTRAINTS:
            await conn.execute(
                text(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {constraint}")
            )
        for idx_name in _LEGACY_UNIQUE_INDEXES:
            res = await conn.execute(
                text(
                    "SELECT indisunique FROM pg_index i "
                    "JOIN pg_class c ON c.oid = i.indexrelid "
                    "WHERE c.relname = :idx_name"
                ),
                {"idx_name": idx_name},
            )
            if res.scalar_one_or_none() is True:
                await conn.execute(text(f"DROP INDEX IF EXISTS {idx_name}"))
        for idx_name, table, cols in _COMPOSITE_UNIQUE_INDEXES:
            await conn.execute(
                text(f"CREATE UNIQUE INDEX IF NOT EXISTS {idx_name} ON {table} ({cols})")
            )


async def close_db() -> None:
    """Dispose the engine cleanly (useful for tests & shutdown)."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None
