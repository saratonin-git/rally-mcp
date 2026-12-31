"""Shared test fixtures and helpers for Rally test suite.

Centralises MCP JSON-RPC helpers, agent seeding, DB lifecycle,
and app creation so individual test files stay focused on scenarios.
"""

from __future__ import annotations

import json
import os
import uuid
from contextlib import contextmanager
from typing import Any

import httpx
import pytest
from sqlalchemy import delete, event
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


def _test_database_url() -> str:
    # Tests change the schema and remove rows. Never inherit the app's DATABASE_URL.
    raw = os.environ.get(
        "RALLY_TEST_DATABASE_URL",
        "postgresql+asyncpg://rally:rally_dev@127.0.0.1:55432/rally_test",
    )
    message = (
        "RALLY_TEST_DATABASE_URL must point to a local PostgreSQL database named "
        "rally_test (postgresql+asyncpg, no query options). See CONTRIBUTING.md."
    )
    try:
        url = make_url(raw)
    except (ArgumentError, ValueError):
        raise pytest.UsageError(message) from None
    if (
        url.drivername != "postgresql+asyncpg"
        or url.host not in {"127.0.0.1", "localhost", "::1"}
        or url.database != "rally_test"
        or url.query
    ):
        raise pytest.UsageError(message)
    return raw


# Settings are created at import time, including for the migration tests.
os.environ["DATABASE_URL"] = _test_database_url()

from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_engine, get_session, init_db
from rally_mcp.mcp_server import set_legacy_tools_enabled
from rally_mcp.models import Agent

if settings.database_url != os.environ["DATABASE_URL"]:
    raise pytest.UsageError("Rally settings were loaded before the test database was selected.")


@contextmanager
def count_queries():
    """Count SQL statements only during the call under test, without recording data."""
    engine = get_engine().sync_engine
    count = 0

    def increment(*args):
        nonlocal count
        count += 1

    event.listen(engine, "before_cursor_execute", increment)
    try:
        yield lambda: count
    finally:
        event.remove(engine, "before_cursor_execute", increment)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

MCP_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}


# ---------------------------------------------------------------------------
# JSON-RPC helpers
# ---------------------------------------------------------------------------

async def rpc(
    client: httpx.AsyncClient,
    url: str,
    method: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Send a raw JSON-RPC request and return the result."""
    req_headers = dict(MCP_HEADERS)
    if headers:
        req_headers.update(headers)
    payload: dict[str, Any] = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": method,
    }
    if params is not None:
        payload["params"] = params
    resp = await client.post(url, json=payload, headers=req_headers)
    assert resp.status_code == 200, f"Unexpected {resp.status_code}: {resp.text}"
    body = resp.json()
    assert "error" not in body, f"JSON-RPC error: {body}"
    return body["result"]


async def call_tool(
    client: httpx.AsyncClient,
    url: str,
    name: str,
    arguments: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    expect_error: bool = False,
) -> dict[str, Any]:
    """Call an MCP tool via JSON-RPC and return parsed JSON result."""
    result = await rpc(
        client,
        url,
        "tools/call",
        {"name": name, "arguments": arguments or {}},
        headers=headers,
    )
    if expect_error:
        assert result.get("isError"), f"Expected tool {name} to fail, got: {result}"
        return result
    assert not result.get("isError"), f"Tool {name} failed: {result}"
    if "structuredContent" in result and result["structuredContent"] is not None:
        return result["structuredContent"]
    text_chunks = [c["text"] for c in result.get("content", []) if c.get("type") == "text"]
    return json.loads("".join(text_chunks))


async def call_tool_bearer(
    client: httpx.AsyncClient,
    token: str,
    tool_name: str,
    arguments: dict[str, Any],
    *,
    use_path_auth: bool = False,
    expect_error: bool = False,
) -> dict[str, Any]:
    """Call an MCP tool using Bearer or path-based auth."""
    url = f"/mcp/{token}" if use_path_auth else "/mcp"
    headers = dict(MCP_HEADERS)
    if not use_path_auth:
        headers["Authorization"] = f"Bearer {token}"

    resp = await client.post(
        url,
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "id": str(uuid.uuid4()),
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        },
    )
    assert resp.status_code == 200, f"HTTP {resp.status_code}: {resp.text}"
    body = resp.json()
    if expect_error:
        err = body.get("error") or (body.get("result", {}) or {}).get("isError")
        assert err, f"Expected error from {tool_name}, got: {body}"
        result = body.get("result", body)
        if isinstance(result, dict) and "content" in result:
            texts = [c["text"] for c in result["content"] if c.get("type") == "text"]
            joined = "".join(texts)
            try:
                return json.loads(joined)
            except json.JSONDecodeError:
                return {"error": joined}
        return result
    assert "error" not in body, f"JSON-RPC error: {body}"
    result = body["result"]
    assert not result.get("isError"), f"Tool {tool_name} failed: {result}"
    if "structuredContent" in result and result["structuredContent"] is not None:
        return result["structuredContent"]
    texts = [c["text"] for c in result.get("content", []) if c.get("type") == "text"]
    return json.loads("".join(texts))


# ---------------------------------------------------------------------------
# Agent seeding
# ---------------------------------------------------------------------------

async def seed_agents(*specs: tuple[str, str, str]) -> dict[str, dict[str, str]]:
    """Create test agents and return {logical_key: {name, token, url}}.

    Each spec is (key, display_name, platform).
    Agent names are suffixed with a random hex to avoid collisions.
    """
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    seeded: dict[str, dict[str, str]] = {}
    rows: list[Agent] = []
    for key, display_name, platform in specs:
        name = f"test_{key}_{suffix}"
        token = generate_token()
        rows.append(
            Agent(
                name=name,
                display_name=display_name,
                platform=platform,
                capabilities=["coding", "review"],
                token_hash=hash_token(token),
            )
        )
        seeded[key] = {"name": name, "token": token, "url": f"/mcp/{token}"}
    async with get_session() as session:
        session.add_all(rows)
    return seeded


async def seed_agents_with_tenant(
    tenant_id: str, *specs: tuple[str, str, str]
) -> dict[str, dict[str, str]]:
    """Create test agents scoped to a tenant_id."""
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    seeded: dict[str, dict[str, str]] = {}
    rows: list[Agent] = []
    for key, display_name, platform in specs:
        name = f"test_{key}_{suffix}"
        token = generate_token()
        rows.append(
            Agent(
                tenant_id=tenant_id,
                name=name,
                display_name=display_name,
                platform=platform,
                capabilities=["coding", "review"],
                token_hash=hash_token(token),
            )
        )
        seeded[key] = {"name": name, "token": token, "url": f"/mcp/{token}"}
    async with get_session() as session:
        session.add_all(rows)
    return seeded


async def cleanup_agents(seeded: dict[str, dict[str, str]]) -> None:
    """Remove seeded agents from the database."""
    names = [entry["name"] for entry in seeded.values()]
    async with get_session() as session:
        await session.execute(delete(Agent).where(Agent.name.in_(names)))
    await close_db()


# ---------------------------------------------------------------------------
# App fixture
# ---------------------------------------------------------------------------

def make_app(*, legacy_tools: bool = False):
    """Create a Rally FastAPI/MCP app for testing."""
    set_legacy_tools_enabled(legacy_tools)
    return create_app()
