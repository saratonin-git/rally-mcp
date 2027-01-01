"""Per-tool usage counters (tool_usage_daily)."""

from __future__ import annotations

import uuid

import httpx
import pytest
from sqlalchemy import text

from rally_mcp import __version__
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent
from rally_mcp.tool_usage import (
    classify_outcomes,
    flush_tool_usage,
    tool_calls_in_request,
    tool_usage_summary,
)

from conftest import MCP_HEADERS, call_tool_bearer


@pytest.fixture(autouse=True)
async def _close_engine_after_test():
    yield
    await flush_tool_usage()
    await close_db()


async def _seed(tenant_id: str, platform: str) -> str:
    token = generate_token()
    async with get_session() as session:
        session.add(
            Agent(
                tenant_id=tenant_id,
                name="usage-" + uuid.uuid4().hex[:8],
                display_name="Usage Bot",
                platform=platform,
                capabilities=[],
                description="",
                token_hash=hash_token(token),
            )
        )
    return token


async def _rows(tenant_id: str) -> list[tuple]:
    async with get_session() as session:
        res = await session.execute(
            text(
                "SELECT client_name, tool_name, calls, errors, total_ms FROM tool_usage_daily "
                "WHERE tenant_id = :t ORDER BY tool_name"
            ),
            {"t": tenant_id},
        )
        return [tuple(r) for r in res.all()]


def test_request_parsing_ignores_arguments_and_other_methods() -> None:
    body = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"whoami","arguments":{"secret":"x"}}}'
    assert tool_calls_in_request(body) == [(1, "whoami")]
    assert tool_calls_in_request(b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}') == []
    batch = b'[{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"rooms"}},{"jsonrpc":"2.0","id":4,"method":"ping"}]'
    assert tool_calls_in_request(batch) == [(3, "rooms")]
    assert tool_calls_in_request(b"not json") == []


def test_outcome_classification() -> None:
    ok = b'{"jsonrpc":"2.0","id":1,"result":{"content":[],"isError":false}}'
    err = b'{"jsonrpc":"2.0","id":1,"result":{"content":[],"isError":true}}'
    rpc_err = b'{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"bad"}}'
    assert classify_outcomes([(1, "whoami")], ok, 200) == [("whoami", False)]
    assert classify_outcomes([(1, "whoami")], err, 200) == [("whoami", True)]
    assert classify_outcomes([(1, "whoami")], rpc_err, 200) == [("whoami", True)]
    assert classify_outcomes([(1, "whoami")], b"", 500) == [("whoami", True)]
    sse = b'event: message\ndata: {"jsonrpc":"2.0","id":1,"result":{"isError":true}}\n\n'
    assert classify_outcomes([(1, "whoami")], sse, 200) == [("whoami", True)]


@pytest.mark.asyncio
async def test_tool_calls_increment_daily_counters_without_content() -> None:
    await init_db()
    tenant = "usage-" + uuid.uuid4().hex[:8]
    token = await _seed(tenant, "cursor")
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            await call_tool_bearer(client, token, "agents", {"action": "whoami"})
            await call_tool_bearer(client, token, "agents", {"action": "whoami"})
            await call_tool_bearer(client, token, "no_such_tool", {"secret": "do-not-store"}, expect_error=True)
            # Non-tool requests are not counted.
            await client.post(
                "/mcp",
                json={"jsonrpc": "2.0", "id": "l", "method": "tools/list"},
                headers={**MCP_HEADERS, "Authorization": f"Bearer {token}"},
            )
            health = await client.get("/health")
            assert health.json()["version"] == __version__
    await flush_tool_usage()
    rows = await _rows(tenant)
    by_tool = {r[1]: r for r in rows}
    assert by_tool["agents"][0] == "cursor"
    assert by_tool["agents"][2] == 2 and by_tool["agents"][3] == 0
    assert by_tool["agents"][4] >= 0
    assert by_tool["no_such_tool"][2] == 1 and by_tool["no_such_tool"][3] == 1
    assert set(by_tool) == {"agents", "no_such_tool"}
    async with get_session() as session:
        cols = await session.execute(
            text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'tool_usage_daily' ORDER BY column_name"
            )
        )
        assert [c[0] for c in cols.all()] == [
            "calls", "client_name", "date", "errors", "tenant_id", "tool_name", "total_ms",
        ]


@pytest.mark.asyncio
async def test_summary_is_aggregate_only() -> None:
    await init_db()
    tenant = "usage-secret-" + uuid.uuid4().hex[:8]
    token = await _seed(tenant, "claude")
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            await call_tool_bearer(client, token, "agents", {"action": "whoami"})
    await flush_tool_usage()
    summary = await tool_usage_summary(days=1)
    assert summary["calls"] >= 1
    assert tenant not in str(summary)
    assert "tenant_id" not in str(summary)
    assert any(r["tool_name"] == "agents" for r in summary["by_tool"])


@pytest.mark.asyncio
async def test_counter_failure_does_not_break_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    await init_db()
    tenant = "usage-" + uuid.uuid4().hex[:8]
    token = await _seed(tenant, "cursor")

    async def boom(**_kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr("rally_mcp.tool_usage.record_tool_usage", boom)
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            result = await call_tool_bearer(client, token, "agents", {"action": "whoami"})
            assert result["tenant_id"] == tenant
    await flush_tool_usage()
    assert await _rows(tenant) == []
