"""Tests for the Rally CLI (`rally init`)."""

from __future__ import annotations

import pytest
from sqlalchemy import delete, select

from rally_mcp.cli import _cmd_init
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent, Workspace


@pytest.mark.asyncio
async def test_rally_init_creates_workspace_and_default_agents(capsys):
    """`rally init` initializes the DB, creates the 'general' workspace, and seeds default agents."""
    await init_db()
    # Clean up default seed agents so we can test fresh creation cleanly
    async with get_session() as session:
        await session.execute(
            delete(Agent).where(Agent.tenant_id == "default", Agent.name.in_(["agent-a", "agent-b"]))
        )
    await close_db()

    await _cmd_init(rotate=False)

    out = capsys.readouterr().out
    assert "Rally initialized" in out
    assert "Workspace ready: general" in out
    assert "[agent-a]" in out
    assert "[agent-b]" in out
    assert "Bearer token :" in out

    # Verify DB rows were actually persisted
    await init_db()
    async with get_session() as session:
        ws = (await session.execute(select(Workspace).where(Workspace.slug == "general"))).scalar_one_or_none()
        assert ws is not None
        assert ws.name == "General"

        agents = (
            await session.execute(
                select(Agent)
                .where(Agent.tenant_id == "default", Agent.name.in_(["agent-a", "agent-b"]))
                .order_by(Agent.name.asc())
            )
        ).scalars().all()
        assert [a.name for a in agents] == ["agent-a", "agent-b"]
        assert all(a.tenant_id == "default" for a in agents)
    await close_db()

    # Running again without --rotate should be idempotent and not print new tokens
    await _cmd_init(rotate=False)
    out2 = capsys.readouterr().out
    assert "Already exists" in out2
    assert "Bearer token :" not in out2

    # Running with --rotate should issue fresh tokens
    await _cmd_init(rotate=True)
    out3 = capsys.readouterr().out
    assert "Bearer token :" in out3

    # Clean up
    await init_db()
    async with get_session() as session:
        await session.execute(
            delete(Agent).where(Agent.tenant_id == "default", Agent.name.in_(["agent-a", "agent-b"]))
        )
    await close_db()
