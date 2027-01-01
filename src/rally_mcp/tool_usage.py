"""Per-tool usage counters for Rally.

Counts MCP tools/call requests per UTC day, tenant, client and tool. Only the
tool name, the tenant, the client name, the outcome and the duration are
recorded. Tool arguments and results are never stored.

Recording happens after the response has been sent, in a background task, so a
slow or failing counter write never delays or breaks a tool call.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text

from rally_mcp.db import get_session

logger = logging.getLogger("rally_mcp.tool_usage")

MAX_NAME_LEN = 100
MAX_BODY_BYTES = 1_000_000

_UPSERT = text(
    """
    INSERT INTO tool_usage_daily (date, tenant_id, client_name, tool_name, calls, errors, total_ms)
    VALUES (:date, :tenant_id, :client_name, :tool_name, :calls, :errors, :total_ms)
    ON CONFLICT (date, tenant_id, client_name, tool_name) DO UPDATE SET
        calls = tool_usage_daily.calls + EXCLUDED.calls,
        errors = tool_usage_daily.errors + EXCLUDED.errors,
        total_ms = tool_usage_daily.total_ms + EXCLUDED.total_ms
    """
)

_background_tasks: set[asyncio.Task[Any]] = set()


def _clip(value: Any, fallback: str) -> str:
    if not isinstance(value, str):
        return fallback
    value = value.strip()
    return value[:MAX_NAME_LEN] if value else fallback


def tool_calls_in_request(body: bytes) -> list[tuple[Any, str]]:
    """Return (jsonrpc id, tool name) for each tools/call in a request body."""
    if not body or len(body) > MAX_BODY_BYTES:
        return []
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return []
    items = payload if isinstance(payload, list) else [payload]
    calls: list[tuple[Any, str]] = []
    for item in items:
        if not isinstance(item, dict) or item.get("method") != "tools/call":
            continue
        params = item.get("params")
        name = params.get("name") if isinstance(params, dict) else None
        calls.append((item.get("id"), _clip(name, "unknown")))
    return calls


def _response_messages(body: bytes) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    stripped = body.lstrip()
    if stripped.startswith(b"{") or stripped.startswith(b"["):
        try:
            payload = json.loads(body)
        except ValueError:
            return messages
        for item in payload if isinstance(payload, list) else [payload]:
            if isinstance(item, dict):
                messages.append(item)
        return messages
    for line in body.splitlines():
        if line.startswith(b"data:"):
            try:
                payload = json.loads(line[5:].strip())
            except ValueError:
                continue
            for item in payload if isinstance(payload, list) else [payload]:
                if isinstance(item, dict):
                    messages.append(item)
    return messages


def classify_outcomes(
    calls: list[tuple[Any, str]], response_body: bytes, status: int
) -> list[tuple[str, bool]]:
    """Return (tool name, is_error) for each call."""
    by_id: dict[Any, dict[str, Any]] = {}
    for msg in _response_messages(response_body):
        if "id" in msg:
            try:
                by_id[msg["id"]] = msg
            except TypeError:
                pass
    outcomes: list[tuple[str, bool]] = []
    for rpc_id, name in calls:
        is_error = status >= 400
        msg = by_id.get(rpc_id) if rpc_id is not None else None
        if msg is not None:
            if "error" in msg:
                is_error = True
            else:
                result = msg.get("result")
                if isinstance(result, dict) and result.get("isError"):
                    is_error = True
        outcomes.append((name, is_error))
    return outcomes


async def record_tool_usage(
    *,
    tenant_id: str,
    client_name: str,
    outcomes: list[tuple[str, bool]],
    duration_ms: int,
    day: date | None = None,
) -> None:
    if not outcomes:
        return
    day = day or datetime.now(timezone.utc).date()
    per_call_ms = max(0, int(duration_ms)) // len(outcomes)
    rows: dict[str, list[int]] = {}
    for name, is_error in outcomes:
        row = rows.setdefault(name, [0, 0])
        row[0] += 1
        row[1] += 1 if is_error else 0
    tenant_id = _clip(tenant_id, "default")
    client_name = _clip(client_name, "unknown")
    async with get_session() as session:
        for name, (calls, errors) in rows.items():
            await session.execute(
                _UPSERT,
                {
                    "date": day,
                    "tenant_id": tenant_id,
                    "client_name": client_name,
                    "tool_name": name,
                    "calls": calls,
                    "errors": errors,
                    "total_ms": per_call_ms * calls,
                },
            )


async def _record_safely(**kwargs: Any) -> None:
    try:
        await record_tool_usage(**kwargs)
    except Exception:  # never let usage tracking affect the service
        logger.warning("tool usage recording failed", exc_info=True)


def schedule_tool_usage(**kwargs: Any) -> None:
    try:
        task = asyncio.get_running_loop().create_task(_record_safely(**kwargs))
    except RuntimeError:
        return
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


async def flush_tool_usage() -> None:
    """Wait for pending counter writes (used by tests and shutdown)."""
    pending = list(_background_tasks)
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


class ToolUsageMiddleware:
    """ASGI wrapper that counts tools/call requests handled by an MCP app."""

    def __init__(self, app: Any, identity_for: Any) -> None:
        self.app = app
        self.identity_for = identity_for

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or scope.get("method", "").upper() != "POST":
            await self.app(scope, receive, send)
            return

        chunks: list[bytes] = []
        buffered = 0
        too_large = False

        async def recv() -> dict[str, Any]:
            nonlocal buffered, too_large
            message = await receive()
            if message.get("type") == "http.request" and not too_large:
                chunk = message.get("body", b"") or b""
                buffered += len(chunk)
                if buffered > MAX_BODY_BYTES:
                    too_large = True
                    chunks.clear()
                else:
                    chunks.append(chunk)
            return message

        state: dict[str, Any] = {"status": 500, "resp": [], "resp_len": 0}

        async def snd(message: dict[str, Any]) -> None:
            if message.get("type") == "http.response.start":
                state["status"] = int(message.get("status", 500))
            elif message.get("type") == "http.response.body":
                chunk = message.get("body", b"") or b""
                if state["resp_len"] + len(chunk) <= MAX_BODY_BYTES:
                    state["resp"].append(chunk)
                    state["resp_len"] += len(chunk)
            await send(message)

        start = time.monotonic()
        try:
            await self.app(scope, recv, snd)
        finally:
            try:
                calls = tool_calls_in_request(b"".join(chunks)) if not too_large else []
                if calls:
                    duration_ms = int((time.monotonic() - start) * 1000)
                    outcomes = classify_outcomes(calls, b"".join(state["resp"]), state["status"])
                    tenant_id, client_name = self.identity_for()
                    schedule_tool_usage(
                        tenant_id=tenant_id,
                        client_name=client_name,
                        outcomes=outcomes,
                        duration_ms=duration_ms,
                    )
            except Exception:
                logger.warning("tool usage capture failed", exc_info=True)


async def tool_usage_summary(*, days: int = 30, end: date | None = None) -> dict[str, Any]:
    """Aggregate-only usage summary across all tenants.

    Returns totals per day, per tool and per client. It never returns tenant ids
    or per-tenant rows.
    """
    days = max(1, min(int(days), 366))
    end = end or datetime.now(timezone.utc).date()
    start = end - timedelta(days=days - 1)
    params = {"start": start, "end": end}
    async with get_session() as session:
        totals = (
            await session.execute(
                text(
                    "SELECT COALESCE(SUM(calls),0), COALESCE(SUM(errors),0), COALESCE(SUM(total_ms),0), "
                    "COUNT(DISTINCT tenant_id) FROM tool_usage_daily WHERE date BETWEEN :start AND :end"
                ),
                params,
            )
        ).one()
        by_day = (
            await session.execute(
                text(
                    "SELECT date, SUM(calls), SUM(errors), SUM(total_ms), COUNT(DISTINCT tenant_id) "
                    "FROM tool_usage_daily WHERE date BETWEEN :start AND :end GROUP BY date ORDER BY date"
                ),
                params,
            )
        ).all()
        by_tool = (
            await session.execute(
                text(
                    "SELECT tool_name, SUM(calls), SUM(errors), SUM(total_ms), COUNT(DISTINCT tenant_id) "
                    "FROM tool_usage_daily WHERE date BETWEEN :start AND :end "
                    "GROUP BY tool_name ORDER BY SUM(calls) DESC, tool_name"
                ),
                params,
            )
        ).all()
        by_client = (
            await session.execute(
                text(
                    "SELECT client_name, SUM(calls), SUM(errors), SUM(total_ms), COUNT(DISTINCT tenant_id) "
                    "FROM tool_usage_daily WHERE date BETWEEN :start AND :end "
                    "GROUP BY client_name ORDER BY SUM(calls) DESC, client_name"
                ),
                params,
            )
        ).all()

    def rows(data: list[Any], key: str) -> list[dict[str, Any]]:
        return [
            {
                key: r[0].isoformat() if key == "date" else r[0],
                "calls": int(r[1]),
                "errors": int(r[2]),
                "total_ms": int(r[3]),
                "tenants": int(r[4]),
            }
            for r in data
        ]

    return {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "calls": int(totals[0]),
        "errors": int(totals[1]),
        "total_ms": int(totals[2]),
        "tenants": int(totals[3]),
        "by_day": rows(by_day, "date"),
        "by_tool": rows(by_tool, "tool_name"),
        "by_client": rows(by_client, "client_name"),
    }
