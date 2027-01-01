"""Outbound webhook signing, recipient resolution, and async retry delivery."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import inspect
import ipaddress
import json
import logging
import re
import secrets
import socket
import time
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import httpx
from sqlalchemy import select, update

from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.models import Agent, AgentWebhook, Artifact, Handoff, Message, Workspace

logger = logging.getLogger("rally_mcp.webhooks")

DEFAULT_WEBHOOK_EVENTS: list[str] = [
    "dm.received",
    "handoff.created",
    "handoff.updated",
    "workspace.message",
    "artifact.uploaded",
]
ROOM_AND_ACTION_WEBHOOK_EVENTS: list[str] = [
    "room.message",
    "room.paused_for_human",
    "trigger.fired",
    "action.requested",
    "action.resolved",
]
VALID_WEBHOOK_EVENTS: set[str] = set(DEFAULT_WEBHOOK_EVENTS) | set(ROOM_AND_ACTION_WEBHOOK_EVENTS)

# Retry delays (seconds) after the initial failed attempt.
# Module-level so tests can override to fast values.
RETRY_BACKOFF_SECONDS: tuple[float, ...] = (5.0, 30.0, 120.0)

_MENTION_RE = re.compile(r"@([A-Za-z0-9_-]+)")

_http_client: httpx.AsyncClient | None = None
_http_transport_override: httpx.AsyncBaseTransport | None = None
_pending_tasks: set[asyncio.Task[Any]] = set()


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso(dt: datetime | None = None) -> str:
    value = dt or _utcnow()
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def generate_webhook_secret() -> str:
    return f"whsec_{secrets.token_urlsafe(32)}"


_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
_NAT64_PREFIX = ipaddress.ip_network("64:ff9b::/96")


class BlockedAddressError(Exception):
    """The webhook host does not resolve exclusively to public addresses."""


def _is_public_ip(value: str) -> bool:
    try:
        ip = ipaddress.ip_address(value.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        # Unwrap IPv4 addresses embedded in IPv6 so they cannot bypass the check.
        embedded = ip.ipv4_mapped or ip.sixtofour
        if embedded is None and ip in _NAT64_PREFIX:
            embedded = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
        if embedded is not None:
            ip = embedded
    return ip.is_global and not ip.is_multicast and not ip.is_reserved


def _local_webhooks_allowed(host: str) -> bool:
    return settings.rally_allow_insecure_webhooks and host in _LOCAL_HOSTS


async def _resolve_host(host: str, port: int) -> list[str]:
    infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(info[4][0] for info in infos))


async def _pin_request(url: str) -> tuple[httpx.URL, dict[str, str], dict[str, Any]]:
    """Resolve once, reject non-public addresses, and target the checked IP directly.

    Connecting to the checked address means a second DNS lookup cannot swap in a private one.
    TLS still verifies the certificate against the original hostname.
    """
    parsed = httpx.URL(url)
    host = parsed.host.lower()
    addresses = await _resolve_host(host, parsed.port or (443 if parsed.scheme == "https" else 80))
    if not addresses:
        raise BlockedAddressError("Webhook host did not resolve.")
    if not _local_webhooks_allowed(host) and not all(_is_public_ip(a) for a in addresses):
        raise BlockedAddressError("Webhook host resolves to a non-public address.")
    # Prefer IPv4, since many container networks have no IPv6 route.
    address = next((a for a in addresses if ":" not in a), addresses[0])
    return (
        parsed.copy_with(host=address),
        {"Host": parsed.netloc.decode("ascii")},
        {"sni_hostname": parsed.raw_host.decode("ascii")},
    )


def validate_webhook_url(url: str) -> str | None:
    """Check a webhook URL's form. Resolved addresses are checked again on every delivery."""
    url = (url or "").strip()
    if not url:
        return "Webhook URL is required."
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if not host:
        return "Webhook URL must include a valid hostname."
    if parsed.username or parsed.password:
        return "Webhook URL must not contain credentials."
    if scheme in {"http", "https"} and _local_webhooks_allowed(host):
        return None
    if host.rstrip(".") == "localhost" or host.rstrip(".").endswith(".localhost"):
        return "Webhook URL must point to a public address."
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        if not _is_public_ip(host):
            return "Webhook URL must point to a public address."
    if scheme == "https":
        return None
    return "Webhook URL must use https://."


def sign_payload(secret: str, raw_body: str, timestamp: int | None = None) -> tuple[int, str]:
    """Compute Stripe-style HMAC-SHA256 signature header: `t=<unix_seconds>,v1=<hex_hmac>`."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    signed_content = f"{ts}.{raw_body}".encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()
    return ts, f"t={ts},v1={digest}"


def extract_mentions(text: str | None) -> set[str]:
    if not text:
        return set()
    return {m.group(1).lower() for m in _MENTION_RE.finditer(text)}


def truncate_preview(text: str | None, max_chars: int = 500) -> str:
    if not text:
        return ""
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 1] + "…"


def build_payload(
    *,
    event_id: str,
    event: str,
    sender: dict[str, Any],
    recipient: dict[str, Any],
    workspace: dict[str, Any] | None,
    data: dict[str, Any],
    timestamp: str | None = None,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event": event,
        "timestamp": timestamp or _utc_iso(),
        "sender": {
            "agent_id": str(sender["agent_id"]),
            "name": sender["name"],
            "display_name": sender.get("display_name", sender["name"]),
        },
        "recipient": {
            "agent_id": str(recipient["agent_id"]),
            "name": recipient["name"],
        },
        "workspace": (
            {"id": str(workspace["id"]), "slug": workspace["slug"]}
            if workspace is not None
            else None
        ),
        "data": {
            "id": str(data["id"]) if data.get("id") is not None else None,
            "title": data.get("title"),
            "preview": truncate_preview(data.get("preview"), 500),
            "artifact_name": data.get("artifact_name"),
        },
    }


def set_http_transport(transport: httpx.AsyncBaseTransport | None) -> None:
    """Inject a custom httpx transport (used in tests) and reset the cached client."""
    global _http_transport_override, _http_client
    _http_transport_override = transport
    _http_client = None


def _get_http_client() -> httpx.AsyncClient:
    global _http_client
    if _http_client is None or _http_client.is_closed:
        kwargs: dict[str, Any] = {
            "timeout": httpx.Timeout(settings.rally_webhook_timeout),
            "follow_redirects": False,
            # Environment proxies would do their own DNS lookup and bypass the address check.
            "trust_env": False,
            # Requests target IPs, so never reuse a connection verified for another hostname.
            "limits": httpx.Limits(max_keepalive_connections=0),
        }
        if _http_transport_override is not None:
            kwargs["transport"] = _http_transport_override
        _http_client = httpx.AsyncClient(**kwargs)
    return _http_client


async def drain_webhooks(timeout: float = 5.0) -> None:
    """Await all currently scheduled background webhook tasks (including tasks spawned by them)."""
    deadline = time.monotonic() + timeout
    while _pending_tasks:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise asyncio.TimeoutError("Timed out waiting for background webhook tasks to finish.")
        tasks = list(_pending_tasks)
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=remaining)
        # An already-complete gather need not yield to the scheduled discard callbacks.
        # Retire only this batch; deliveries spawned by it still need to drain.
        _pending_tasks.difference_update(tasks)


async def close_webhook_client() -> None:
    """Cancel pending webhook tasks and close the shared HTTP client on app shutdown."""
    global _http_client
    for task in list(_pending_tasks):
        if not task.done():
            task.cancel()
    if _pending_tasks:
        await asyncio.gather(*list(_pending_tasks), return_exceptions=True)
    _pending_tasks.clear()
    if _http_client is not None and not _http_client.is_closed:
        await _http_client.aclose()
    _http_client = None


def _track_task(coro: Any) -> asyncio.Task[Any]:
    task = asyncio.create_task(coro)
    _pending_tasks.add(task)
    task.add_done_callback(_pending_tasks.discard)
    return task


async def _record_delivery_result(
    *,
    webhook_id: uuid.UUID,
    event_id: str,
    status_code: int | None,
    error: str | None,
    succeeded: bool,
) -> None:
    now = _utcnow()
    try:
        async with get_session() as session:
            if succeeded:
                stmt = (
                    update(AgentWebhook)
                    .where(AgentWebhook.id == webhook_id)
                    .values(
                        last_status_code=status_code,
                        last_delivery_at=now,
                        last_error=None,
                        last_event_id=event_id,
                        failure_count=0,
                        updated_at=now,
                    )
                )
            else:
                stmt = (
                    update(AgentWebhook)
                    .where(AgentWebhook.id == webhook_id)
                    .values(
                        last_status_code=status_code,
                        last_delivery_at=now,
                        last_error=error,
                        last_event_id=event_id,
                        failure_count=AgentWebhook.failure_count + 1,
                        updated_at=now,
                    )
                )
            await session.execute(stmt)
    except Exception:
        logger.exception("Failed to persist webhook delivery telemetry for webhook %s", webhook_id)


def _should_retry(status_code: int | None) -> bool:
    if status_code is None:
        return True
    return status_code == 429 or status_code >= 500


async def _send_once(
    *,
    url: str,
    secret: str,
    auth_header_name: str | None,
    auth_header_value: str | None,
    event: str,
    event_id: str,
    raw_body: str,
) -> tuple[bool, int | None, str | None]:
    _, signature = sign_payload(secret, raw_body)
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "rally-webhooks/0.2",
        "X-Hub-Signature": signature,
        "X-Hub-Event": event,
        "X-Hub-Event-Id": event_id,
    }
    if auth_header_name and auth_header_value:
        headers[auth_header_name] = auth_header_value

    problem = validate_webhook_url(url)
    if problem:
        return False, None, f"Blocked: {problem}"
    client = _get_http_client()
    try:
        target: httpx.URL | str = url
        extensions: dict[str, Any] = {}
        if _http_transport_override is None:
            target, host_header, extensions = await _pin_request(url)
            headers.update(host_header)
        resp = await client.post(
            target, content=raw_body.encode("utf-8"), headers=headers, extensions=extensions
        )
        if 200 <= resp.status_code < 300:
            return True, resp.status_code, None
        snippet = (resp.text or "").strip()[:300]
        err = f"HTTP {resp.status_code}" + (f": {snippet}" if snippet else "")
        return False, resp.status_code, err
    except BlockedAddressError as exc:
        return False, None, f"Blocked: {exc}"
    except httpx.TimeoutException as exc:
        return False, None, f"Timeout: {exc}"
    except httpx.HTTPError as exc:
        return False, None, f"HTTP error: {exc}"
    except Exception as exc:
        return False, None, f"Unexpected error: {exc}"


async def _deliver_with_retries(
    *,
    webhook_id: uuid.UUID,
    url: str,
    secret: str,
    auth_header_name: str | None,
    auth_header_value: str | None,
    event: str,
    payload: dict[str, Any],
) -> None:
    event_id = payload["event_id"]
    raw_body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    delays = (0.0, *RETRY_BACKOFF_SECONDS)

    last_status: int | None = None
    last_error: str | None = None

    for attempt_idx, delay in enumerate(delays):
        if delay > 0:
            await asyncio.sleep(delay)

        ok, status_code, error = await _send_once(
            url=url,
            secret=secret,
            auth_header_name=auth_header_name,
            auth_header_value=auth_header_value,
            event=event,
            event_id=event_id,
            raw_body=raw_body,
        )
        last_status = status_code
        last_error = error

        if ok:
            await _record_delivery_result(
                webhook_id=webhook_id,
                event_id=event_id,
                status_code=status_code,
                error=None,
                succeeded=True,
            )
            return

        if (error and error.startswith("Blocked:")) or not _should_retry(status_code):
            break

        if attempt_idx < len(delays) - 1:
            logger.warning(
                "Webhook %s delivery failed (attempt %d/%d, status=%s): %s",
                webhook_id,
                attempt_idx + 1,
                len(delays),
                status_code,
                error,
            )

    await _record_delivery_result(
        webhook_id=webhook_id,
        event_id=event_id,
        status_code=last_status,
        error=last_error,
        succeeded=False,
    )


async def _resolve_workspace_participants(session: Any, workspace_id: uuid.UUID) -> set[str]:
    participants: set[str] = set()

    ws = (await session.execute(select(Workspace).where(Workspace.id == workspace_id))).scalar_one_or_none()
    if ws and ws.created_by:
        participants.add(ws.created_by)

    msg_senders = (
        await session.execute(
            select(Message.from_agent).where(Message.workspace_id == workspace_id).distinct()
        )
    ).scalars().all()
    participants.update(n for n in msg_senders if n)

    handoff_rows = (
        await session.execute(
            select(Handoff.from_agent, Handoff.to_agent).where(Handoff.workspace_id == workspace_id)
        )
    ).all()
    for from_a, to_a in handoff_rows:
        if from_a:
            participants.add(from_a)
        if to_a:
            participants.add(to_a)

    art_creators = (
        await session.execute(
            select(Artifact.created_by).where(Artifact.workspace_id == workspace_id).distinct()
        )
    ).scalars().all()
    participants.update(n for n in art_creators if n)

    return participants


async def _resolve_and_dispatch(
    *,
    event: str,
    sender: dict[str, Any],
    workspace: dict[str, Any] | None,
    data: dict[str, Any],
    target_agents: set[str] | None = None,
    required_capability: str | None = None,
    mention_text: str | None = None,
    tenant_id: str = "default",
) -> None:
    try:
        sender_name = sender["name"]
        candidate_names: set[str] = set(target_agents or set())
        candidate_names.update(extract_mentions(mention_text))

        async with get_session() as session:
            if event in {"workspace.message", "artifact.uploaded"} and workspace is not None:
                ws_uuid = uuid.UUID(str(workspace["id"]))
                candidate_names.update(await _resolve_workspace_participants(session, ws_uuid))

            if event == "handoff.created" and not target_agents and required_capability:
                all_agents = (
                    await session.execute(select(Agent).where(Agent.tenant_id == tenant_id))
                ).scalars().all()
                for ag in all_agents:
                    if required_capability in (ag.capabilities or []):
                        candidate_names.add(ag.name)

            # Strict echo-loop prevention: never fire a webhook back to the sender.
            candidate_names.discard(sender_name)
            if not candidate_names:
                return

            rows = (
                await session.execute(
                    select(Agent, AgentWebhook)
                    .join(AgentWebhook, AgentWebhook.agent_id == Agent.id)
                    .where(
                        Agent.tenant_id == tenant_id,
                        Agent.name.in_(candidate_names),
                        AgentWebhook.enabled.is_(True),
                    )
                )
            ).all()

            deliveries: list[tuple[Agent, AgentWebhook]] = []
            for agent_row, webhook_row in rows:
                if agent_row.name == sender_name:
                    continue
                subscribed = webhook_row.events or []
                if event in subscribed:
                    deliveries.append((agent_row, webhook_row))

        for agent_row, webhook_row in deliveries:
            payload = build_payload(
                event_id=str(uuid.uuid4()),
                event=event,
                sender=sender,
                recipient={"agent_id": str(agent_row.id), "name": agent_row.name},
                workspace=workspace,
                data=data,
            )
            _track_task(
                _deliver_with_retries(
                    webhook_id=webhook_row.id,
                    url=webhook_row.url,
                    secret=webhook_row.secret,
                    auth_header_name=webhook_row.auth_header_name,
                    auth_header_value=webhook_row.auth_header_value,
                    event=event,
                    payload=payload,
                )
            )
    except Exception:
        logger.exception("Error resolving/dispatching webhook event %s", event)


async def _deliver_targeted_direct(
    *,
    event_type: str,
    target_agent: str,
    payload: dict[str, Any],
    webhook_url: str | None = None,
    sender_name: str | None = None,
    tenant_id: str = "default",
) -> None:
    """Deliver a targeted event to a specific agent (via room webhook_url or AgentWebhook)."""
    try:
        if sender_name and target_agent == sender_name:
            return

        async with get_session() as session:
            agent_row = (
                await session.execute(
                    select(Agent).where(
                        Agent.tenant_id == tenant_id,
                        Agent.name == target_agent,
                    )
                )
            ).scalar_one_or_none()
            webhook_row = None
            if agent_row is not None:
                webhook_row = (
                    await session.execute(
                        select(AgentWebhook).where(
                            AgentWebhook.agent_id == agent_row.id,
                            AgentWebhook.enabled.is_(True),
                        )
                    )
                ).scalar_one_or_none()

        target_url = webhook_url or (webhook_row.url if webhook_row is not None else None)
        if not target_url:
            return

        event_id = str(uuid.uuid4())
        envelope = {
            "event_id": event_id,
            "event": event_type,
            "timestamp": _utc_iso(),
            "recipient": {"name": target_agent},
            "data": payload,
        }

        if webhook_row is not None and (webhook_url is None or webhook_url == webhook_row.url):
            _track_task(
                _deliver_with_retries(
                    webhook_id=webhook_row.id,
                    url=webhook_row.url,
                    secret=webhook_row.secret,
                    auth_header_name=webhook_row.auth_header_name,
                    auth_header_value=webhook_row.auth_header_value,
                    event=event_type,
                    payload=envelope,
                )
            )
            return

        raw_body = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False)
        await _send_once(
            url=target_url,
            secret=generate_webhook_secret(),
            auth_header_name=None,
            auth_header_value=None,
            event=event_type,
            event_id=event_id,
            raw_body=raw_body,
        )
    except Exception:
        logger.exception("Error delivering targeted webhook event %s to %s", event_type, target_agent)


def dispatch_event(
    event_type: str | None = None,
    target_agent: str | None = None,
    payload: dict[str, Any] | None = None,
    *,
    event: str | None = None,
    sender: dict[str, Any] | None = None,
    workspace: dict[str, Any] | None = None,
    data: dict[str, Any] | None = None,
    target_agents: set[str] | None = None,
    required_capability: str | None = None,
    mention_text: str | None = None,
    webhook_url: str | None = None,
    sender_name: str | None = None,
    tenant_id: str = "default",
) -> None:
    """Schedule non-blocking webhook resolution and delivery on the running event loop.

    Supports both:
    - v1 keyword-based dispatch (`event=..., sender=..., workspace=..., data=...`)
    - Targeted dispatch (`dispatch_event(event_type, target_agent, payload, ...)`)
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return

    if event_type is not None and target_agent is not None:
        if sender_name and target_agent == sender_name:
            return
        _track_task(
            _deliver_targeted_direct(
                event_type=event_type,
                target_agent=target_agent,
                payload=payload or {},
                webhook_url=webhook_url,
                sender_name=sender_name,
                tenant_id=tenant_id,
            )
        )
        return

    if event is not None and sender is not None and data is not None:
        _track_task(
            _resolve_and_dispatch(
                event=event,
                sender=sender,
                workspace=workspace,
                data=data,
                target_agents=target_agents,
                required_capability=required_capability,
                mention_text=mention_text,
                tenant_id=tenant_id,
            )
        )


async def emit_targeted_event(
    event_type: str,
    target_agent: str,
    payload: dict[str, Any],
    *,
    webhook_url: str | None = None,
    sender_name: str | None = None,
    tenant_id: str = "default",
) -> None:
    """Invoke `dispatch_event` for targeted notifications (supports sync or async test hooks)."""
    if sender_name and target_agent == sender_name:
        return
    result = dispatch_event(
        event_type,
        target_agent,
        payload,
        webhook_url=webhook_url,
        sender_name=sender_name,
        tenant_id=tenant_id,
    )
    if inspect.isawaitable(result):
        await result


async def deliver_test_webhook(agent: Agent) -> dict[str, Any]:
    """Synchronously deliver a `webhook.test` event to the caller's configured webhook."""
    async with get_session() as session:
        webhook = (
            await session.execute(select(AgentWebhook).where(AgentWebhook.agent_id == agent.id))
        ).scalar_one_or_none()
        if webhook is None:
            return {"error": "No webhook configured. Call `register_webhook` first."}
        webhook_id = webhook.id
        url = webhook.url
        secret = webhook.secret
        auth_header_name = webhook.auth_header_name
        auth_header_value = webhook.auth_header_value

    event_id = str(uuid.uuid4())
    payload = build_payload(
        event_id=event_id,
        event="webhook.test",
        sender={
            "agent_id": str(agent.id),
            "name": agent.name,
            "display_name": agent.display_name,
        },
        recipient={"agent_id": str(agent.id), "name": agent.name},
        workspace=None,
        data={
            "id": event_id,
            "title": "Webhook test event",
            "preview": f"Test ping from rally_mcp for agent '{agent.name}'.",
            "artifact_name": None,
        },
    )
    raw_body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)

    start = time.monotonic()
    ok, status_code, error = await _send_once(
        url=url,
        secret=secret,
        auth_header_name=auth_header_name,
        auth_header_value=auth_header_value,
        event="webhook.test",
        event_id=event_id,
        raw_body=raw_body,
    )
    duration_ms = round((time.monotonic() - start) * 1000, 1)

    await _record_delivery_result(
        webhook_id=webhook_id,
        event_id=event_id,
        status_code=status_code,
        error=error,
        succeeded=ok,
    )

    return {
        "delivered": ok,
        "event": "webhook.test",
        "event_id": event_id,
        "url": url,
        "status_code": status_code,
        "duration_ms": duration_ms,
        "error": error,
    }


# ---------------------------------------------------------------------------
# Tenant / host-platform push webhooks (metadata-only, exact wire contract)
# ---------------------------------------------------------------------------

TENANT_WEBHOOK_EVENTS: tuple[str, ...] = ("message.created", "action.requested")
VALID_TENANT_WEBHOOK_EVENTS: set[str] = set(TENANT_WEBHOOK_EVENTS)
TENANT_WEBHOOK_TIMEOUT_SECONDS: float = 5.0
TENANT_WEBHOOK_MAX_CONSECUTIVE_FAILURES: int = 20


def sign_rally_webhook(
    secret: str, raw_body: str, timestamp: int | None = None
) -> tuple[int, str]:
    """Compute X-Rally-Signature header value: v1=<hex HMAC-SHA256(secret, "{ts}.{raw_body}")>."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    signed_content = f"{ts}.{raw_body}".encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()
    return ts, f"v1={digest}"


def validate_tenant_webhook_url(url: str) -> str | None:
    """Strictly validate a tenant webhook URL: HTTPS only, public host/IP, no credentials."""
    url = (url or "").strip()
    if not url:
        return "Webhook URL is required."
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme != "https":
        return "Webhook URL must use https://."
    if not host:
        return "Webhook URL must include a valid hostname."
    if parsed.username or parsed.password:
        return "Webhook URL must not contain credentials."
    if host.rstrip(".") == "localhost" or host.rstrip(".").endswith(".localhost"):
        return "Webhook URL must point to a public address."
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        if not _is_public_ip(host):
            return "Webhook URL must point to a public address."
    return None


async def _pin_tenant_request(url: str) -> tuple[httpx.URL, dict[str, str], dict[str, Any]]:
    """Resolve host once, reject any non-public IP (no localhost override), and pin the target IP."""
    parsed = httpx.URL(url)
    host = parsed.host.lower()
    addresses = await _resolve_host(host, parsed.port or 443)
    if not addresses:
        raise BlockedAddressError("Webhook host did not resolve.")
    if not all(_is_public_ip(a) for a in addresses):
        raise BlockedAddressError("Webhook host resolves to a non-public address.")
    address = next((a for a in addresses if ":" not in a), addresses[0])
    return (
        parsed.copy_with(host=address),
        {"Host": parsed.netloc.decode("ascii")},
        {"sni_hostname": parsed.raw_host.decode("ascii")},
    )


async def _record_tenant_webhook_result(
    *,
    webhook_id: uuid.UUID,
    event_id: str,
    status_code: int | None,
    error: str | None,
    succeeded: bool,
) -> None:
    from rally_mcp.models import TenantWebhook

    now = _utcnow()
    try:
        async with get_session() as session:
            wh = (
                await session.execute(
                    select(TenantWebhook)
                    .where(TenantWebhook.id == webhook_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if wh is None:
                return
            wh.last_status_code = status_code
            wh.last_delivery_at = now
            wh.last_event_id = event_id
            wh.updated_at = now
            if succeeded:
                wh.last_error = None
                wh.failure_count = 0
            else:
                wh.last_error = error
                wh.failure_count = (wh.failure_count or 0) + 1
                if wh.failure_count >= TENANT_WEBHOOK_MAX_CONSECUTIVE_FAILURES:
                    wh.enabled = False
    except Exception:
        logger.exception("Failed to persist tenant webhook delivery telemetry for %s", webhook_id)


async def _send_tenant_webhook_once(
    *,
    url: str,
    secret: str,
    event_id: str,
    raw_body: str,
) -> tuple[bool, int | None, str | None]:
    problem = validate_tenant_webhook_url(url)
    if problem:
        return False, None, f"Blocked: {problem}"

    ts, signature = sign_rally_webhook(secret, raw_body)
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "rally-webhooks/1.0",
        "X-Rally-Event-Id": event_id,
        "X-Rally-Timestamp": str(ts),
        "X-Rally-Signature": signature,
    }
    client = _get_http_client()
    try:
        target: httpx.URL | str = url
        extensions: dict[str, Any] = {}
        if _http_transport_override is None:
            target, host_header, extensions = await _pin_tenant_request(url)
            headers.update(host_header)
        resp = await client.post(
            target,
            content=raw_body.encode("utf-8"),
            headers=headers,
            extensions=extensions,
            timeout=httpx.Timeout(TENANT_WEBHOOK_TIMEOUT_SECONDS),
        )
        if 200 <= resp.status_code < 300:
            return True, resp.status_code, None
        snippet = (resp.text or "").strip()[:300]
        err = f"HTTP {resp.status_code}" + (f": {snippet}" if snippet else "")
        return False, resp.status_code, err
    except BlockedAddressError as exc:
        return False, None, f"Blocked: {exc}"
    except httpx.TimeoutException as exc:
        return False, None, f"Timeout: {exc}"
    except httpx.HTTPError as exc:
        return False, None, f"HTTP error: {exc}"
    except Exception as exc:
        return False, None, f"Unexpected error: {exc}"


async def _deliver_tenant_webhook_with_retries(
    *,
    webhook_id: uuid.UUID,
    url: str,
    secret: str,
    payload: dict[str, Any],
) -> None:
    event_id = payload["event_id"]
    raw_body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    delays = (0.0, *RETRY_BACKOFF_SECONDS)

    last_status: int | None = None
    last_error: str | None = None

    for attempt_idx, delay in enumerate(delays):
        if delay > 0:
            await asyncio.sleep(delay)

        ok, status_code, error = await _send_tenant_webhook_once(
            url=url,
            secret=secret,
            event_id=event_id,
            raw_body=raw_body,
        )
        last_status = status_code
        last_error = error

        if ok:
            await _record_tenant_webhook_result(
                webhook_id=webhook_id,
                event_id=event_id,
                status_code=status_code,
                error=None,
                succeeded=True,
            )
            return

        if (error and error.startswith("Blocked:")) or not _should_retry(status_code):
            break

        if attempt_idx < len(delays) - 1:
            logger.warning(
                "Tenant webhook %s delivery failed (attempt %d/%d, status=%s): %s",
                webhook_id,
                attempt_idx + 1,
                len(delays),
                status_code,
                error,
            )

    await _record_tenant_webhook_result(
        webhook_id=webhook_id,
        event_id=event_id,
        status_code=last_status,
        error=last_error,
        succeeded=False,
    )


def build_tenant_webhook_payload(
    *,
    event: str,
    tenant_id: str,
    created_at: str | None = None,
    room_slug: str | None = None,
    message_id: str | None = None,
    action_id: str | None = None,
    from_client: str,
    from_agent_id: str | None = None,
    from_agent_name: str | None = None,
    to_agent_id: str | None = None,
    to_thread_id: str | None = None,
    event_id: str | None = None,
) -> dict[str, Any]:
    """Build the locked metadata-only webhook payload (no message content or request instruction)."""
    return {
        "event": event,
        "event_id": event_id or str(uuid.uuid4()),
        "tenant_id": tenant_id,
        "created_at": created_at or _utc_iso(),
        "room_slug": room_slug,
        "message_id": message_id,
        "action_id": action_id,
        "from": {
            "client": from_client,
            "agent_id": from_agent_id,
            "agent_name": from_agent_name,
        },
        "to": (
            {"agent_id": to_agent_id, "thread_id": to_thread_id}
            if to_agent_id is not None
            else None
        ),
    }


async def _dispatch_tenant_event_async(
    *,
    event: str,
    tenant_id: str,
    created_at: str | None = None,
    room_slug: str | None = None,
    message_id: str | None = None,
    action_id: str | None = None,
    from_client: str,
    from_agent_id: str | None = None,
    from_agent_name: str | None = None,
    to_client: str | None = None,
    to_agent_id: str | None = None,
    to_thread_id: str | None = None,
) -> None:
    from rally_mcp.models import TenantWebhook

    # Never deliver a webhook for an agent's own message/action (matched by agent_id).
    if from_agent_id is not None and to_agent_id is not None and from_agent_id == to_agent_id:
        return

    try:
        async with get_session() as session:
            webhooks = (
                await session.execute(
                    select(TenantWebhook).where(
                        TenantWebhook.tenant_id == tenant_id,
                        TenantWebhook.enabled.is_(True),
                    )
                )
            ).scalars().all()

        if not webhooks:
            return

        for wh in webhooks:
            subscribed = set(wh.events or [])
            if event not in subscribed:
                continue

            if wh.client_name:
                if event == "action.requested":
                    if to_client and wh.client_name != to_client:
                        continue
                    if not to_client and wh.client_name == from_client:
                        continue
                elif event == "message.created":
                    if to_client is not None:
                        if wh.client_name != to_client:
                            continue
                    elif wh.client_name == from_client:
                        continue

            payload = build_tenant_webhook_payload(
                event=event,
                tenant_id=tenant_id,
                created_at=created_at,
                room_slug=room_slug,
                message_id=message_id,
                action_id=action_id,
                from_client=from_client,
                from_agent_id=from_agent_id,
                from_agent_name=from_agent_name,
                to_agent_id=to_agent_id,
                to_thread_id=to_thread_id,
            )
            _track_task(
                _deliver_tenant_webhook_with_retries(
                    webhook_id=wh.id,
                    url=wh.url,
                    secret=wh.secret,
                    payload=payload,
                )
            )
    except Exception:
        logger.exception("Error dispatching tenant webhook event %s for tenant %s", event, tenant_id)


def dispatch_tenant_webhook_event(
    *,
    event: str,
    tenant_id: str,
    created_at: str | None = None,
    room_slug: str | None = None,
    message_id: str | None = None,
    action_id: str | None = None,
    from_client: str,
    from_agent_id: str | None = None,
    from_agent_name: str | None = None,
    to_client: str | None = None,
    to_agent_id: str | None = None,
    to_thread_id: str | None = None,
) -> None:
    """Schedule non-blocking tenant webhook delivery on the running event loop."""
    if from_agent_id is not None and to_agent_id is not None and from_agent_id == to_agent_id:
        return
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    _track_task(
        _dispatch_tenant_event_async(
            event=event,
            tenant_id=tenant_id,
            created_at=created_at,
            room_slug=room_slug,
            message_id=message_id,
            action_id=action_id,
            from_client=from_client,
            from_agent_id=from_agent_id,
            from_agent_name=from_agent_name,
            to_client=to_client,
            to_agent_id=to_agent_id,
            to_thread_id=to_thread_id,
        )
    )


def _serialize_tenant_webhook(wh: Any) -> dict[str, Any]:
    return {
        "webhook_id": str(wh.id),
        "url": wh.url,
        "events": list(wh.events or []),
        "scope": "client" if wh.client_name else "tenant",
        "client": wh.client_name or None,
        "enabled": wh.enabled,
        "failure_count": wh.failure_count,
        "last_status_code": wh.last_status_code,
        "last_delivery_at": _utc_iso(wh.last_delivery_at) if wh.last_delivery_at else None,
        "last_error": wh.last_error,
        "last_event_id": wh.last_event_id,
        "created_at": _utc_iso(wh.created_at) if wh.created_at else None,
        "updated_at": _utc_iso(wh.updated_at) if wh.updated_at else None,
    }


async def set_tenant_webhook_service(
    caller: Agent,
    *,
    url: str,
    events: list[str] | None = None,
    client_only: bool = False,
) -> dict[str, Any]:
    """Create or update the caller's tenant (or per-client) push webhook."""
    from rally_mcp.models import TenantWebhook

    url_clean = (url or "").strip()
    url_err = validate_tenant_webhook_url(url_clean)
    if url_err:
        return {"error": url_err}

    if _http_transport_override is None:
        try:
            await _pin_tenant_request(url_clean)
        except BlockedAddressError as exc:
            return {"error": str(exc)}
        except OSError:
            return {"error": "Webhook host did not resolve."}

    chosen_events = list(TENANT_WEBHOOK_EVENTS) if events is None else list(dict.fromkeys(events))
    if not chosen_events:
        return {"error": f"events must not be empty. Allowed: {list(TENANT_WEBHOOK_EVENTS)}."}
    invalid = [e for e in chosen_events if e not in VALID_TENANT_WEBHOOK_EVENTS]
    if invalid:
        return {"error": f"Unknown event(s): {invalid}. Allowed: {list(TENANT_WEBHOOK_EVENTS)}."}

    tid = getattr(caller, "tenant_id", "default")
    client_key = caller.name if client_only else ""
    now = _utcnow()

    async with get_session() as session:
        existing = (
            await session.execute(
                select(TenantWebhook)
                .where(
                    TenantWebhook.tenant_id == tid,
                    TenantWebhook.client_name == client_key,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()

        if existing is None:
            secret = generate_webhook_secret()
            wh = TenantWebhook(
                id=uuid.uuid4(),
                tenant_id=tid,
                client_name=client_key,
                url=url_clean,
                events=chosen_events,
                secret=secret,
                enabled=True,
                failure_count=0,
                created_at=now,
                updated_at=now,
            )
            session.add(wh)
            await session.flush()
            out = _serialize_tenant_webhook(wh)
            out["secret"] = secret
            return out

        existing.url = url_clean
        existing.events = chosen_events
        existing.enabled = True
        existing.failure_count = 0
        existing.updated_at = now
        await session.flush()
        out = _serialize_tenant_webhook(existing)
        out["secret"] = None
        out["note"] = "Existing secret preserved (shown only once on creation). Call rotate_webhook_secret to issue a new secret."
        return out


async def get_tenant_webhook_service(
    caller: Agent,
    *,
    client_only: bool = False,
) -> dict[str, Any]:
    """Read-only lookup of the caller's tenant (or per-client) webhook configuration."""
    from rally_mcp.models import TenantWebhook

    tid = getattr(caller, "tenant_id", "default")
    client_key = caller.name if client_only else ""
    async with get_session() as session:
        wh = (
            await session.execute(
                select(TenantWebhook).where(
                    TenantWebhook.tenant_id == tid,
                    TenantWebhook.client_name == client_key,
                )
            )
        ).scalar_one_or_none()
        if wh is None:
            return {"configured": False, "webhook": None}
        return {"configured": True, "webhook": _serialize_tenant_webhook(wh)}


async def delete_tenant_webhook_service(
    caller: Agent,
    *,
    client_only: bool = False,
) -> dict[str, Any]:
    """Delete the caller's tenant (or per-client) webhook."""
    from sqlalchemy import delete as sa_delete
    from rally_mcp.models import TenantWebhook

    tid = getattr(caller, "tenant_id", "default")
    client_key = caller.name if client_only else ""
    async with get_session() as session:
        res = await session.execute(
            sa_delete(TenantWebhook).where(
                TenantWebhook.tenant_id == tid,
                TenantWebhook.client_name == client_key,
            )
        )
        deleted = (res.rowcount or 0) > 0
    return {"deleted": deleted, "scope": "client" if client_only else "tenant"}


async def rotate_tenant_webhook_secret_service(
    caller: Agent,
    *,
    client_only: bool = False,
) -> dict[str, Any]:
    """Rotate the HMAC signing secret for the caller's tenant (or per-client) webhook."""
    from rally_mcp.models import TenantWebhook

    tid = getattr(caller, "tenant_id", "default")
    client_key = caller.name if client_only else ""
    now = _utcnow()
    async with get_session() as session:
        wh = (
            await session.execute(
                select(TenantWebhook)
                .where(
                    TenantWebhook.tenant_id == tid,
                    TenantWebhook.client_name == client_key,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if wh is None:
            return {"error": "No webhook configured. Call set_webhook first."}
        new_secret = generate_webhook_secret()
        wh.secret = new_secret
        wh.updated_at = now
        await session.flush()
        return {
            "webhook_id": str(wh.id),
            "secret": new_secret,
            "scope": "client" if client_only else "tenant",
        }
