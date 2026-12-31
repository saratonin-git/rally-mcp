"""First run and token recovery with rally-mcp."""

from __future__ import annotations

import argparse
import re
import uuid

import pytest
from sqlalchemy import delete, select

from rally_mcp.cli import _cmd_create_agent, _cmd_init, main
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent, Workspace


@pytest.mark.parametrize("args", [
    ["create-agent", "   "], ["create-agent", "x" * 101],
    ["create-agent", "test", "--tenant", "  "], ["list-agents", "--tenant", ""],
])
def test_invalid_identifiers_fail_before_connecting(args, monkeypatch, capsys):
    monkeypatch.setattr("rally_mcp.cli.init_db", lambda: pytest.fail("unexpected DB connection"))
    with pytest.raises(SystemExit) as error:
        main(args)
    assert error.value.code == 2
    assert "1 to 100 characters" in capsys.readouterr().err


@pytest.mark.asyncio
async def test_rally_init_creates_workspace_and_default_agents(capsys):
    """An existing workspace in another tenant must not affect first or repeat setup."""
    other = uuid.uuid4().hex
    await init_db()
    async with get_session() as session:
        session.add(Workspace(tenant_id=other, slug="general", name="Other", created_by="test"))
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
    tokens = re.findall(r"Bearer token\s*:\s*(\S+)", out)
    assert len(set(tokens)) == 2 and all(out.count(token) == 1 for token in tokens)
    assert "Authorization: Bearer <token>" in out and "/mcp/" not in out

    # Verify DB rows were actually persisted
    await init_db()
    async with get_session() as session:
        ws = await session.scalar(select(Workspace).where(
            Workspace.tenant_id == "default", Workspace.slug == "general"
        ))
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
    assert "create-agent agent-a --rotate" in out2 and "init --rotate" in out2
    await _cmd_create_agent(argparse.Namespace(
        name="agent-a", tenant="default", rotate=True, capabilities="", display_name=None,
        platform="mcp", description="",
    ))
    single = capsys.readouterr().out
    assert single.count("Bearer token :") == 1 and "/mcp/" not in single
    async with get_session() as session:
        for agent in agents:
            current = await session.get(Agent, agent.id)
            assert (current.token_hash != agent.token_hash) == (agent.name == "agent-a")
    await close_db()

    # Running with --rotate should issue fresh tokens
    await _cmd_init(rotate=True)
    out3 = capsys.readouterr().out
    assert out3.count("Bearer token :") == 2

    # Clean up
    await init_db()
    async with get_session() as session:
        await session.execute(delete(Workspace).where(Workspace.tenant_id == other))
        await session.execute(
            delete(Agent).where(Agent.tenant_id == "default", Agent.name.in_(["agent-a", "agent-b"]))
        )
    await close_db()
