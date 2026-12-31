"""Regression tests for webhook, OAuth, proxy and schema-upgrade hardening."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import uuid
from pathlib import Path

import asyncpg
import httpx
import pytest
from sqlalchemy import select, text
from starlette.requests import Request

from rally_mcp import debug_mirror, mcp_oauth_server, webhooks
from rally_mcp.actions import request_action_service
from rally_mcp.app import create_app
from rally_mcp.auth import hash_token
from rally_mcp.config import settings
from rally_mcp.db import get_engine, get_session, init_db
from rally_mcp.discovery import register_session_service
from rally_mcp.models import Agent, OAuthTokenRecord
from rally_mcp.oauth import RallyOAuthProvider, _client_ip
from rally_mcp.rooms import post_room_message_service
from test_oauth import _complete_oauth_login, _register_client, _reset_db_pool, oauth_env  # noqa: F401


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/x",
        "https://10.0.0.5/x",
        "https://192.168.1.1/x",
        "https://169.254.169.254/latest/meta-data",
        "https://[::1]/x",
        "https://[::ffff:10.0.0.5]/x",
        "https://[64:ff9b::a00:5]/x",
        "https://localhost/x",
        "https://user:pass@example.com/x",
        "http://example.com/x",
    ],
)
def test_webhook_url_rejects_unsafe_targets(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rally_allow_insecure_webhooks", False)
    assert webhooks.validate_webhook_url(url)


def test_webhook_url_allows_public_and_opted_in_localhost(monkeypatch: pytest.MonkeyPatch) -> None:
    assert webhooks.validate_webhook_url("https://example.com/x") is None
    monkeypatch.setattr(settings, "rally_allow_insecure_webhooks", True)
    assert webhooks.validate_webhook_url("http://localhost:9000/x") is None


@pytest.mark.parametrize("addresses", [["10.0.0.5"], ["93.184.216.34", "169.254.169.254"], ["fd00::1"]])
async def test_delivery_blocks_hostname_resolving_to_private_address(
    addresses: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def resolve(_host: str, _port: int) -> list[str]:
        return addresses

    monkeypatch.setattr(webhooks, "_http_transport_override", None)
    monkeypatch.setattr(webhooks, "_resolve_host", resolve)
    ok, status, error = await webhooks._send_once(
        url="https://hooks.example.com/x", secret="s", auth_header_name=None, auth_header_value=None,
        event="e", event_id="1", raw_body="{}",
    )
    assert (ok, status) == (False, None)
    assert error and error.startswith("Blocked:")


async def test_delivery_connects_to_the_checked_address(monkeypatch: pytest.MonkeyPatch) -> None:
    lookups = 0

    async def resolve(_host: str, _port: int) -> list[str]:
        nonlocal lookups
        lookups += 1
        return ["93.184.216.34"]

    monkeypatch.setattr(webhooks, "_resolve_host", resolve)
    target, headers, extensions = await webhooks._pin_request("https://hooks.example.com:8443/x?y=1")
    assert str(target) == "https://93.184.216.34:8443/x?y=1"
    assert headers == {"Host": "hooks.example.com:8443"}
    assert extensions == {"sni_hostname": "hooks.example.com"}
    assert lookups == 1


@pytest.mark.parametrize(
    ("trusted", "peer", "forwarded", "expected"),
    [
        ("", "198.51.100.7", "1.2.3.4", "198.51.100.7"),
        ("10.0.0.0/8", "198.51.100.7", "1.2.3.4", "198.51.100.7"),
        ("10.0.0.0/8", "10.0.0.2", "1.2.3.4, 203.0.113.9, 10.0.0.3", "203.0.113.9"),
        ("10.0.0.0/8", "10.0.0.2", "garbage", "10.0.0.2"),
    ],
)
def test_proxy_headers_need_a_trusted_peer(
    trusted: str, peer: str, forwarded: str, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "rally_trusted_proxies", trusted)
    monkeypatch.setattr(settings, "rally_client_ip_header", "x-forwarded-for")
    scope = {"type": "http", "client": (peer, 1), "headers": [(b"x-forwarded-for", forwarded.encode())]}
    assert _client_ip(Request(scope)) == expected


async def test_registration_limit_is_per_address(oauth_env, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: F811
    monkeypatch.setattr(settings, "rally_oauth_register_ip_hourly_limit", 2)
    net = f"2001:db8:{uuid.uuid4().hex[:4]}"
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:

            async def register(ip: str) -> int:
                body = {
                    "client_name": "Limit",
                    "redirect_uris": ["https://client.example.com/callback"],
                    "token_endpoint_auth_method": "none",
                    "grant_types": ["authorization_code", "refresh_token"],
                    "response_types": ["code"],
                }
                return (await client.post("/register", json=body, headers={"CF-Connecting-IP": ip})).status_code

            assert [await register(f"{net}::1") for _ in range(3)] == [201, 201, 400]
            assert await register(f"{net}::2") == 201


async def _family_rows(access_token: str) -> list[OAuthTokenRecord]:
    async with get_session() as session:
        row = await session.get(OAuthTokenRecord, hash_token(access_token))
        assert row is not None and row.family_id is not None
        stmt = select(OAuthTokenRecord).where(OAuthTokenRecord.family_id == row.family_id)
        return list((await session.execute(stmt)).scalars())


async def test_refresh_reuse_and_revocation_end_the_whole_family(oauth_env) -> None:  # noqa: F811
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            suffix = uuid.uuid4().hex[:4]
            reg = await _register_client(client, client_name="Family")
            cid = reg["client_id"]

            async def login() -> dict:
                return await _complete_oauth_login(
                    client, oauth_env, client_id=cid, email=f"family-{suffix}@example.com",
                    client_ip=f"2001:db8:5::{suffix}",
                )

            async def refresh(token: str) -> httpx.Response:
                return await client.post(
                    "/token", data={"grant_type": "refresh_token", "refresh_token": token, "client_id": cid}
                )

            first = await login()
            other = await login()
            rotated = await refresh(first["refresh_token"])
            assert rotated.status_code == 200, rotated.text
            assert (await refresh(first["refresh_token"])).status_code == 400
            assert (await refresh(rotated.json()["refresh_token"])).status_code == 400
            rows = await _family_rows(first["access_token"])
            assert len(rows) == 4 and all(r.revoked_at for r in rows)
            # A separate sign-in is a separate family and keeps working.
            assert not any(r.revoked_at for r in await _family_rows(other["access_token"]))

            provider = RallyOAuthProvider()
            token = await provider.load_access_token(other["access_token"])
            assert token is not None
            await provider.revoke_token(token)
            assert all(r.revoked_at for r in await _family_rows(other["access_token"]))


async def test_init_db_upgrades_existing_tables() -> None:
    await init_db()
    async with get_engine().begin() as conn:
        await conn.execute(text("ALTER TABLE oauth_tokens DROP COLUMN family_id"))
        await conn.execute(text("ALTER TABLE oauth_clients DROP COLUMN registration_ip"))
    await init_db()
    async with get_session() as session:
        await session.execute(text("SELECT family_id FROM oauth_tokens LIMIT 1"))
        await session.execute(text("SELECT registration_ip FROM oauth_clients LIMIT 1"))


async def test_alembic_upgrades_from_previous_release() -> None:
    base = settings.database_url
    name = f"rally_mig_{uuid.uuid4().hex[:8]}"
    admin = await asyncpg.connect(base.replace("+asyncpg", ""))
    try:
        await admin.execute(f"CREATE DATABASE {name}")
        url = base.rsplit("/", 1)[0] + f"/{name}"
        for revision in ("a8f4c1e2b901", "head"):
            result = subprocess.run(
                [sys.executable, "-m", "alembic", "upgrade", revision],
                cwd=Path(__file__).parent.parent, env={**os.environ, "DATABASE_URL": url},
                capture_output=True, text=True,
            )
            assert result.returncode == 0, result.stderr[-2000:]
        conn = await asyncpg.connect(url.replace("+asyncpg", ""))
        try:
            await conn.execute("SELECT family_id FROM oauth_tokens")
            await conn.execute("SELECT registration_ip FROM oauth_clients")
        finally:
            await conn.close()
    finally:
        await admin.execute(f"DROP DATABASE IF EXISTS {name}")
        await admin.close()


async def test_debug_mirror_never_contains_content(monkeypatch: pytest.MonkeyPatch) -> None:
    await init_db()
    posted: list[str] = []

    async def capture(_url: str, body: str) -> None:
        posted.append(body)

    monkeypatch.setattr(settings, "rally_debug_mirror_webhook_url", "https://hooks.example.com/x")
    monkeypatch.setattr(debug_mirror, "_post_mirror", capture)
    suffix = uuid.uuid4().hex[:8]
    async with get_session() as session:
        agent = Agent(
            tenant_id=f"mirror-{suffix}", name=f"mirror_{suffix}", display_name="Mirror",
            platform="cli", capabilities=[], token_hash=hash_token(suffix),
        )
        session.add(agent)
    secret = "TOPSECRET"
    await register_session_service(agent, current_topic=secret)
    await post_room_message_service(agent, room_slug=f"room-{suffix}", content=secret)
    await request_action_service(
        agent, to_agent=agent.name, action_type="read_file", resource=secret, instruction=secret
    )
    await asyncio.sleep(0)
    joined = "\n".join(posted)
    assert "room.message" in joined and "session.registered" in joined
    assert secret not in joined


async def test_list_rooms_applies_limit_after_activity_order(monkeypatch: pytest.MonkeyPatch) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    async with get_session() as session:
        agent = Agent(
            tenant_id=f"order-{suffix}", name=f"order_{suffix}", display_name="Order",
            platform="cli", capabilities=[], token_hash=hash_token(f"order-{suffix}"),
        )
        session.add(agent)
    for slug in ("oldest", "middle", "newest", "oldest"):
        result = await post_room_message_service(agent, room_slug=slug, content="hi", expects_reply=False)
        assert "error" not in result, result
    monkeypatch.setattr(mcp_oauth_server, "require_current_agent", lambda: agent)
    result = await mcp_oauth_server.list_rooms(limit=1)
    assert [room["slug"] for room in result["rooms"]] == ["oldest"]
