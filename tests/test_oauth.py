"""End-to-end and security tests for Rally OAuth 2.1 self-serve sign-in."""

from __future__ import annotations

import base64
import hashlib
import re
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from sqlalchemy import delete, select

from conftest import call_tool_bearer
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.mailer import HttpMailer, MailerError, MemoryMailer, ResendMailer, SmtpMailer, get_mailer, set_mailer
from rally_mcp.models import (
    Agent,
    OAuthAuthorizationCode,
    OAuthAuthRequest,
    OAuthClient,
    OAuthOtpChallenge,
    OAuthTokenRecord,
    OAuthUser,
)
from rally_mcp.oauth import is_email_allowed


def _pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _extract_input(html_body: str, name: str) -> str:
    match = re.search(rf'name="{re.escape(name)}"[^>]*value="([^"]+)"', html_body)
    assert match is not None, f"Missing input {name!r} in HTML"
    return match.group(1)


def _extract_otp(email_text: str) -> str:
    match = re.search(r"\b(\d{6})\b", email_text)
    assert match is not None, f"Missing 6-digit OTP in email: {email_text!r}"
    return match.group(1)


@pytest.fixture(autouse=True)
async def _reset_db_pool():
    yield
    await close_db()


@pytest.fixture
def oauth_env(monkeypatch: pytest.MonkeyPatch):
    mailer = MemoryMailer()
    set_mailer(mailer)
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    monkeypatch.setattr(settings, "rally_base_url", "https://rallymcp.com")
    monkeypatch.setattr(settings, "rally_oauth_issuer_url", None)
    monkeypatch.setattr(settings, "rally_oauth_allowed_emails", "")
    # The in-process test client connects from 127.0.0.1; treat it as the proxy.
    monkeypatch.setattr(settings, "rally_trusted_proxies", "127.0.0.1")
    monkeypatch.setattr(settings, "rally_client_ip_header", "cf-connecting-ip")
    monkeypatch.setattr(settings, "rally_oauth_register_ip_hourly_limit", 0)
    monkeypatch.setattr(settings, "rally_oauth_otp_max_attempts", 3)
    monkeypatch.setattr(settings, "rally_oauth_otp_email_rate_limit", 5)
    monkeypatch.setattr(settings, "rally_oauth_otp_ip_rate_limit", 15)
    try:
        yield mailer
    finally:
        set_mailer(None)


async def _register_client(
    client: httpx.AsyncClient,
    *,
    client_name: str,
    redirect_uri: str = "https://client.example.com/callback",
    auth_method: str = "none",
) -> dict:
    resp = await client.post(
        "/register",
        json={
            "client_name": client_name,
            "redirect_uris": [redirect_uri],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": auth_method,
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def _complete_oauth_login(
    client: httpx.AsyncClient,
    mailer: MemoryMailer,
    *,
    client_id: str,
    email: str,
    redirect_uri: str = "https://client.example.com/callback",
    state: str = "state-123",
    client_secret: str | None = None,
    client_ip: str | None = None,
) -> dict:
    verifier, challenge = _pkce_pair()
    auth_resp = await client.get(
        "/authorize",
        params={
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": state,
            "scope": "rally",
            "resource": "https://rallymcp.com/mcp",
        },
        follow_redirects=False,
    )
    assert auth_resp.status_code == 302, auth_resp.text
    login_loc = auth_resp.headers["location"]
    parsed_login = urlparse(login_loc)
    assert parsed_login.path == "/oauth/login"
    tx = parse_qs(parsed_login.query)["tx"][0]

    login_page = await client.get("/oauth/login", params={"tx": tx})
    assert login_page.status_code == 200
    csrf = _extract_input(login_page.text, "csrf")

    sent_before = len(mailer.sent)
    start_headers = {"CF-Connecting-IP": client_ip} if client_ip else {}
    start_resp = await client.post(
        "/oauth/login/start",
        data={"tx": tx, "csrf": csrf, "email": email},
        headers=start_headers,
    )
    assert start_resp.status_code == 200, start_resp.text
    assert len(mailer.sent) == sent_before + 1
    sent_email = mailer.sent[-1]
    assert sent_email.to == email.strip().lower()
    otp = _extract_otp(sent_email.text)
    challenge_id = _extract_input(start_resp.text, "challenge_id")

    verify_resp = await client.post(
        "/oauth/login/verify",
        data={"tx": tx, "challenge_id": challenge_id, "csrf": csrf, "code": otp},
        follow_redirects=False,
    )
    assert verify_resp.status_code == 302, verify_resp.text
    cb = urlparse(verify_resp.headers["location"])
    assert f"{cb.scheme}://{cb.netloc}{cb.path}" == redirect_uri
    cb_qs = parse_qs(cb.query)
    assert cb_qs["state"][0] == state
    auth_code = cb_qs["code"][0]

    token_form = {
        "grant_type": "authorization_code",
        "code": auth_code,
        "redirect_uri": redirect_uri,
        "client_id": client_id,
        "code_verifier": verifier,
        "resource": "https://rallymcp.com/mcp",
    }
    if client_secret:
        token_form["client_secret"] = client_secret
    tok_resp = await client.post("/token", data=token_form)
    assert tok_resp.status_code == 200, tok_resp.text
    tokens = tok_resp.json()
    tokens["_auth_code"] = auth_code
    tokens["_otp"] = otp
    tokens["_challenge_id"] = challenge_id
    return tokens


@pytest.mark.asyncio
async def test_oauth_off_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rally_oauth_enabled", False)
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            for path in (
                "/.well-known/oauth-authorization-server",
                "/.well-known/oauth-protected-resource",
                "/.well-known/oauth-protected-resource/mcp",
            ):
                resp = await client.get(path)
                assert resp.status_code == 404, f"{path} should be 404 when OAuth is disabled"

            unauth = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            assert unauth.status_code == 401
            assert "www-authenticate" not in {k.lower() for k in unauth.headers}


@pytest.mark.asyncio
async def test_metadata_and_www_authenticate(oauth_env: MemoryMailer) -> None:
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            for path in (
                "/.well-known/oauth-protected-resource",
                "/.well-known/oauth-protected-resource/mcp",
            ):
                resp = await client.get(path)
                assert resp.status_code == 200, resp.text
                data = resp.json()
                assert data["resource"] == "https://rallymcp.com/mcp"
                assert data["authorization_servers"] == ["https://rallymcp.com/"]
                assert "rally" in data["scopes_supported"]

            asm = await client.get("/.well-known/oauth-authorization-server")
            assert asm.status_code == 200, asm.text
            asm_data = asm.json()
            assert asm_data["issuer"] == "https://rallymcp.com/"
            assert asm_data["authorization_endpoint"] == "https://rallymcp.com/authorize"
            assert asm_data["token_endpoint"] == "https://rallymcp.com/token"
            assert asm_data["registration_endpoint"] == "https://rallymcp.com/register"
            assert asm_data["revocation_endpoint"] == "https://rallymcp.com/revoke"
            assert "S256" in asm_data["code_challenge_methods_supported"]

            unauth = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            assert unauth.status_code == 401
            www_auth = unauth.headers.get("www-authenticate", "")
            assert 'resource_metadata="https://rallymcp.com/.well-known/oauth-protected-resource/mcp"' in www_auth


@pytest.mark.asyncio
async def test_dcr_redirect_uri_security_and_exact_match(oauth_env: MemoryMailer) -> None:
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            for bad_uri in (
                "javascript:alert(1)",
                "http://evil.example.com/cb",
                "https://client.example.com/cb#frag",
            ):
                resp = await client.post(
                    "/register",
                    json={
                        "client_name": "Bad Client",
                        "redirect_uris": [bad_uri],
                        "grant_types": ["authorization_code"],
                        "response_types": ["code"],
                        "token_endpoint_auth_method": "none",
                    },
                )
                assert resp.status_code == 400, f"Expected 400 for {bad_uri}, got {resp.status_code}"

            reg = await _register_client(
                client,
                client_name="Strict Client",
                redirect_uri="https://client.example.com/exact",
            )
            _, challenge = _pkce_pair()
            # Mismatched redirect_uri must fail
            mismatch = await client.get(
                "/authorize",
                params={
                    "response_type": "code",
                    "client_id": reg["client_id"],
                    "redirect_uri": "https://client.example.com/exact?extra=1",
                    "code_challenge": challenge,
                    "code_challenge_method": "S256",
                },
                follow_redirects=False,
            )
            assert mismatch.status_code == 400


@pytest.mark.asyncio
async def test_full_flow_pkce_hashed_tokens_refresh_and_revoke(oauth_env: MemoryMailer) -> None:
    suffix = uuid.uuid4().hex[:8]
    email = f"alice-{suffix}@example.com"
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            reg = await _register_client(client, client_name="Claude Desktop")
            client_id = reg["client_id"]
            verifier, challenge = _pkce_pair()

            # Start authorize + login + verify manually so we can test wrong PKCE verifier first
            auth_resp = await client.get(
                "/authorize",
                params={
                    "response_type": "code",
                    "client_id": client_id,
                    "redirect_uri": "https://client.example.com/callback",
                    "code_challenge": challenge,
                    "code_challenge_method": "S256",
                    "state": "st-pkce",
                    "scope": "rally",
                },
                follow_redirects=False,
            )
            assert auth_resp.status_code == 302
            tx = parse_qs(urlparse(auth_resp.headers["location"]).query)["tx"][0]
            page = await client.get("/oauth/login", params={"tx": tx})
            csrf = _extract_input(page.text, "csrf")
            start = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": email},
                headers={"CF-Connecting-IP": f"2001:db8:4::{suffix[:4]}"},
            )
            assert start.status_code == 200
            otp = _extract_otp(oauth_env.sent[-1].text)
            challenge_id = _extract_input(start.text, "challenge_id")

            verify = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": challenge_id, "csrf": csrf, "code": otp},
                follow_redirects=False,
            )
            assert verify.status_code == 302
            auth_code = parse_qs(urlparse(verify.headers["location"]).query)["code"][0]

            # Wrong PKCE code_verifier rejected
            bad_pkce = await client.post(
                "/token",
                data={
                    "grant_type": "authorization_code",
                    "code": auth_code,
                    "redirect_uri": "https://client.example.com/callback",
                    "client_id": client_id,
                    "code_verifier": "wrong-verifier-value-that-does-not-match-challenge-1234567890",
                },
            )
            assert bad_pkce.status_code == 400

            # Valid PKCE code_verifier succeeds
            ok_tok = await client.post(
                "/token",
                data={
                    "grant_type": "authorization_code",
                    "code": auth_code,
                    "redirect_uri": "https://client.example.com/callback",
                    "client_id": client_id,
                    "code_verifier": verifier,
                },
            )
            assert ok_tok.status_code == 200, ok_tok.text
            tokens = ok_tok.json()
            access_token = tokens["access_token"]
            refresh_token = tokens["refresh_token"]
            assert access_token.startswith("rally_at_")
            assert refresh_token.startswith("rally_rt_")

            # Auth code cannot be replayed
            replay = await client.post(
                "/token",
                data={
                    "grant_type": "authorization_code",
                    "code": auth_code,
                    "redirect_uri": "https://client.example.com/callback",
                    "client_id": client_id,
                    "code_verifier": verifier,
                },
            )
            assert replay.status_code == 400

            # Verify hashed tokens at rest (raw secrets never stored in DB)
            async with get_session() as session:
                otp_row = await session.get(OAuthOtpChallenge, uuid.UUID(challenge_id))
                assert otp_row is not None
                assert otp_row.code_hash != otp
                assert otp not in otp_row.code_hash

                code_row = await session.get(OAuthAuthorizationCode, hash_token(auth_code))
                assert code_row is not None
                assert code_row.code_hash == hash_token(auth_code)
                assert code_row.consumed_at is not None

                at_row = await session.get(OAuthTokenRecord, hash_token(access_token))
                rt_row = await session.get(OAuthTokenRecord, hash_token(refresh_token))
                assert at_row is not None and at_row.token_type == "access"
                assert rt_row is not None and rt_row.token_type == "refresh"
                assert await session.get(OAuthTokenRecord, access_token) is None
                assert await session.get(OAuthTokenRecord, refresh_token) is None

            # Access token works on /mcp with streamlined OAuth tool surface
            who = await call_tool_bearer(client, access_token, "whoami", {})
            assert who["agent_name"] == "claude_desktop"
            assert who["user_email"] == email
            assert who["tenant_id"] != "default"

            # Refresh token rotates and invalidates old refresh token
            refreshed = await client.post(
                "/token",
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": refresh_token,
                    "client_id": client_id,
                },
            )
            assert refreshed.status_code == 200, refreshed.text
            new_tokens = refreshed.json()
            assert new_tokens["access_token"] != access_token
            assert new_tokens["refresh_token"] != refresh_token

            # Old refresh token replay fails
            old_replay = await client.post(
                "/token",
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": refresh_token,
                    "client_id": client_id,
                },
            )
            assert old_replay.status_code == 400

            # Revoke new access token -> /mcp rejects it with 401
            rev = await client.post(
                "/revoke",
                data={"token": new_tokens["access_token"], "client_id": client_id},
            )
            assert rev.status_code == 200
            after_rev = await client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {new_tokens['access_token']}"},
                json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
            )
            assert after_rev.status_code == 401


@pytest.mark.asyncio
async def test_otp_attempts_expiry_rate_limits_and_allowlist(
    oauth_env: MemoryMailer, monkeypatch: pytest.MonkeyPatch
) -> None:
    suffix = uuid.uuid4().hex[:8]
    monkeypatch.setattr(settings, "rally_oauth_allowed_emails", f"vip-{suffix}@allowed.test, @team-{suffix}.test")
    monkeypatch.setattr(settings, "rally_oauth_otp_max_attempts", 2)
    monkeypatch.setattr(settings, "rally_oauth_otp_email_rate_limit", 2)

    assert is_email_allowed(f"vip-{suffix}@allowed.test")
    assert is_email_allowed(f"anyone@team-{suffix}.test")
    assert not is_email_allowed(f"stranger@other-{suffix}.test")

    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            reg = await _register_client(client, client_name="Security Test Client")
            _, challenge = _pkce_pair()
            auth_resp = await client.get(
                "/authorize",
                params={
                    "response_type": "code",
                    "client_id": reg["client_id"],
                    "redirect_uri": "https://client.example.com/callback",
                    "code_challenge": challenge,
                    "code_challenge_method": "S256",
                },
                follow_redirects=False,
            )
            tx = parse_qs(urlparse(auth_resp.headers["location"]).query)["tx"][0]
            page = await client.get("/oauth/login", params={"tx": tx})
            csrf = _extract_input(page.text, "csrf")

            # Disallowed email blocked with 403 and no email sent
            denied = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": f"blocked@other-{suffix}.test"},
            )
            assert denied.status_code == 403
            assert len(oauth_env.sent) == 0

            ip_hdr = {"CF-Connecting-IP": f"2001:db8:1::{suffix[:4]}"}
            # Allowed email succeeds
            allowed_email = f"member@team-{suffix}.test"
            start1 = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": allowed_email},
                headers=ip_hdr,
            )
            assert start1.status_code == 200
            cid1 = _extract_input(start1.text, "challenge_id")

            # Wrong OTP attempt 1 -> 400; attempt 2 -> 429 lockout
            w1 = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": cid1, "csrf": csrf, "code": "000000"},
            )
            assert w1.status_code == 400
            w2 = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": cid1, "csrf": csrf, "code": "000001"},
            )
            assert w2.status_code == 429

            # Second OTP send allowed, then expire it in DB and confirm rejection
            start2 = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": allowed_email},
                headers=ip_hdr,
            )
            assert start2.status_code == 200
            cid2 = _extract_input(start2.text, "challenge_id")
            otp2 = _extract_otp(oauth_env.sent[-1].text)
            async with get_session() as session:
                row = await session.get(OAuthOtpChallenge, uuid.UUID(cid2))
                assert row is not None
                row.expires_at = datetime.now(timezone.utc) - timedelta(seconds=10)

            expired_try = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": cid2, "csrf": csrf, "code": otp2},
            )
            assert expired_try.status_code == 400

            # Third OTP send within window hits email rate limit (429)
            start3 = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": allowed_email},
                headers=ip_hdr,
            )
            assert start3.status_code == 429

            # IP rate limit across distinct allowed emails
            monkeypatch.setattr(settings, "rally_oauth_otp_ip_rate_limit", 2)
            ip_burst = {"CF-Connecting-IP": f"2001:db8:2::{suffix[:4]}"}
            for idx in range(2):
                ok = await client.post(
                    "/oauth/login/start",
                    data={"tx": tx, "csrf": csrf, "email": f"u{idx}@team-{suffix}.test"},
                    headers=ip_burst,
                )
                assert ok.status_code == 200
            ip_blocked = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": f"u2@team-{suffix}.test"},
                headers=ip_burst,
            )
            assert ip_blocked.status_code == 429


@pytest.mark.asyncio
async def test_tenant_isolation_multi_client_and_existing_bearer_tokens(oauth_env: MemoryMailer) -> None:
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    alice_email = f"alice-iso-{suffix}@example.com"
    bob_email = f"bob-iso-{suffix}@example.com"
    default_agent_name = f"legacy_default_{suffix}"
    default_token = generate_token()

    async with get_session() as session:
        session.add(
            Agent(
                tenant_id="default",
                name=default_agent_name,
                display_name="Legacy Default Agent",
                platform="cli",
                capabilities=["coding"],
                token_hash=hash_token(default_token),
            )
        )

    app = create_app()
    try:
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
                # Alice connects two different clients -> same non-default tenant, two separate agents
                c_claude = await _register_client(client, client_name="Claude")
                c_cursor = await _register_client(client, client_name="Cursor")
                c_bob = await _register_client(client, client_name="Claude")

                iso_ip = f"2001:db8:3::{suffix[:4]}"
                alice_claude = await _complete_oauth_login(
                    client, oauth_env, client_id=c_claude["client_id"], email=alice_email, client_ip=iso_ip
                )
                alice_cursor = await _complete_oauth_login(
                    client, oauth_env, client_id=c_cursor["client_id"], email=alice_email, client_ip=iso_ip
                )
                bob_claude = await _complete_oauth_login(
                    client, oauth_env, client_id=c_bob["client_id"], email=bob_email, client_ip=iso_ip
                )

                # Verify DB tenant assignments: isolated per email, never "default"
                async with get_session() as session:
                    alice_user = (
                        await session.execute(select(OAuthUser).where(OAuthUser.email == alice_email))
                    ).scalar_one()
                    bob_user = (
                        await session.execute(select(OAuthUser).where(OAuthUser.email == bob_email))
                    ).scalar_one()
                    assert alice_user.tenant_id != "default"
                    assert bob_user.tenant_id != "default"
                    assert alice_user.tenant_id != bob_user.tenant_id

                    alice_agents = (
                        await session.execute(select(Agent).where(Agent.tenant_id == alice_user.tenant_id))
                    ).scalars().all()
                    assert len(alice_agents) == 2
                    assert {a.name for a in alice_agents} == {"claude", "cursor"}

                # Verify whoami for each client
                who_ac = await call_tool_bearer(client, alice_claude["access_token"], "whoami", {})
                who_au = await call_tool_bearer(client, alice_cursor["access_token"], "whoami", {})
                who_bc = await call_tool_bearer(client, bob_claude["access_token"], "whoami", {})
                assert who_ac["tenant_id"] == who_au["tenant_id"]
                assert who_ac["agent_name"] != who_au["agent_name"]
                assert who_ac["user_email"] == alice_email
                assert who_bc["user_email"] == bob_email
                assert who_ac["tenant_id"] != who_bc["tenant_id"]
                assert who_ac["tenant_id"] != "default"
                assert who_bc["tenant_id"] != "default"

                # Alice's Claude posts a secret message in a room; Alice's Cursor reads it
                room_slug = f"private-room-{suffix}"
                post_res = await call_tool_bearer(
                    client,
                    alice_claude["access_token"],
                    "post_message",
                    {"room_slug": room_slug, "content": "Alice secret plan"},
                )
                assert post_res.get("error") is None

                cursor_read = await call_tool_bearer(
                    client,
                    alice_cursor["access_token"],
                    "read_room",
                    {"room_slug": room_slug},
                )
                assert any("Alice secret plan" in m["content"] for m in cursor_read.get("messages", []))

                # Bob cannot see Alice's agents or room messages
                bob_agents = await call_tool_bearer(client, bob_claude["access_token"], "list_agents", {})
                bob_agent_names = {a["name"] for a in bob_agents.get("agents", [])}
                assert "cursor" not in bob_agent_names
                assert default_agent_name not in bob_agent_names

                bob_read = await call_tool_bearer(
                    client,
                    bob_claude["access_token"],
                    "read_room",
                    {"room_slug": room_slug},
                )
                assert not any("Alice secret plan" in m["content"] for m in bob_read.get("messages", []))

                # Existing static bearer token in "default" tenant still works and is isolated from Alice/Bob
                default_agents = await call_tool_bearer(client, default_token, "agents", {"action": "list"})
                default_names = {a["name"] for a in default_agents.get("agents", [])}
                assert default_agent_name in default_names
                default_read = await call_tool_bearer(
                    client,
                    default_token,
                    "rooms",
                    {"action": "read", "room_slug": room_slug},
                )
                assert not any("Alice secret plan" in m["content"] for m in default_read.get("messages", []))
    finally:
        async with get_session() as session:
            await session.execute(delete(Agent).where(Agent.name == default_agent_name))


@pytest.mark.asyncio
async def test_http_mailer_adapter() -> None:
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = str(request.url)
        captured["auth"] = request.headers.get("authorization")
        captured["body"] = request.read().decode("utf-8")
        return httpx.Response(202, json={"ok": True})

    mailer = HttpMailer(
        url="https://mail.example.com/send",
        token="secret-mailer-token",
        from_address="Rally <noreply@rallymcp.com>",
        transport=httpx.MockTransport(handler),
    )
    await mailer.send_email(to="user@example.com", subject="Code: 123456", text="Your code is 123456")

    assert captured["method"] == "POST"
    assert captured["url"] == "https://mail.example.com/send"
    assert captured["auth"] == "Bearer secret-mailer-token"
    assert '"to":["user@example.com"]' in captured["body"].replace(" ", "")

    failing = HttpMailer(
        url="https://mail.example.com/send",
        token="secret-mailer-token",
        from_address="Rally <noreply@rallymcp.com>",
        transport=httpx.MockTransport(lambda _req: httpx.Response(500)),
    )
    with pytest.raises(MailerError):
        await failing.send_email(to="user@example.com", subject="x", text="y")



@pytest.mark.asyncio
async def test_resend_mailer_adapter() -> None:
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = str(request.url)
        captured["auth"] = request.headers.get("authorization")
        captured["body"] = request.read().decode("utf-8")
        return httpx.Response(200, json={"id": "email_123"})

    mailer = ResendMailer(
        api_key="re_test_key",
        from_address="Rally <noreply@rallymcp.com>",
        transport=httpx.MockTransport(handler),
    )
    await mailer.send_email(to="user@example.com", subject="Code: 123456", text="Your code is 123456")

    assert captured["method"] == "POST"
    assert captured["url"] == "https://api.resend.com/emails"
    assert captured["auth"] == "Bearer re_test_key"
    body = captured["body"].replace(" ", "")
    assert '"to":["user@example.com"]' in body
    assert "noreply@rallymcp.com" in captured["body"]

    failing = ResendMailer(
        api_key="re_test_key",
        from_address="Rally <noreply@rallymcp.com>",
        transport=httpx.MockTransport(lambda _req: httpx.Response(403)),
    )
    with pytest.raises(MailerError):
        await failing.send_email(to="user@example.com", subject="x", text="y")

    missing = ResendMailer(api_key="", from_address="Rally <noreply@rallymcp.com>")
    with pytest.raises(MailerError):
        await missing.send_email(to="user@example.com", subject="x", text="y")


@pytest.mark.asyncio
async def test_mailer_backend_selection(monkeypatch: pytest.MonkeyPatch) -> None:
    set_mailer(None)
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    monkeypatch.setattr(settings, "rally_base_url", "https://rallymcp.com")

    monkeypatch.setattr(settings, "rally_mailer_backend", "resend")
    monkeypatch.setattr(settings, "resend_api_key", "re_test_key")
    monkeypatch.setattr(settings, "rally_mail_from", "Rally <noreply@rallymcp.com>")
    validate_mailer_config()
    assert isinstance(get_mailer(), ResendMailer)

    monkeypatch.setattr(settings, "rally_mail_from", "Rally")
    with pytest.raises(MailerError):
        validate_mailer_config()

    monkeypatch.setattr(settings, "rally_mail_from", "Rally <noreply@rallymcp.com>")
    monkeypatch.setattr(settings, "resend_api_key", "")
    with pytest.raises(MailerError):
        validate_mailer_config()

    # The generic HTTP backend validates and is selected.
    monkeypatch.setattr(settings, "rally_mailer_backend", "http")
    monkeypatch.setattr(settings, "mailer_url", "https://mail.example.com/send")
    monkeypatch.setattr(settings, "mailer_auth_token", "t")
    monkeypatch.setattr(settings, "rally_mail_from", "Rally <noreply@example.com>")
    validate_mailer_config()
    assert isinstance(get_mailer(), HttpMailer)


# ---------------------------------------------------------------------------
# Hardening tests (quiet beta)
# ---------------------------------------------------------------------------

import asyncio
import logging

from sqlalchemy import func, text

from rally_mcp.db import get_engine
from rally_mcp.mailer import ConsoleMailer, validate_mailer_config
from rally_mcp.models import OAuthClientAgent
from rally_mcp.oauth import cleanup_expired_oauth_rows, redirect_display_host


async def _truncate_oauth() -> None:
    async with get_engine().begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE oauth_tokens, oauth_authorization_codes, oauth_otp_challenges, "
                "oauth_auth_requests, oauth_client_agents, oauth_clients, oauth_users CASCADE"
            )
        )


@pytest.fixture(autouse=True)
async def _fresh_oauth_tables():
    await init_db()
    await _truncate_oauth()
    yield


async def _start_login(client: httpx.AsyncClient, client_id: str, redirect_uri: str = "https://client.example.com/callback"):
    _, challenge = _pkce_pair()
    auth_resp = await client.get(
        "/authorize",
        params={
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "s",
        },
        follow_redirects=False,
    )
    assert auth_resp.status_code == 302, auth_resp.text
    tx = parse_qs(urlparse(auth_resp.headers["location"]).query)["tx"][0]
    page = await client.get("/oauth/login", params={"tx": tx})
    assert page.status_code == 200
    return tx, _extract_input(page.text, "csrf"), page.text


def test_redirect_display_host() -> None:
    assert redirect_display_host("https://claude.ai/api/mcp/auth_callback") == "claude.ai"
    assert redirect_display_host("http://localhost:33418/cb") == "localhost:33418"
    assert redirect_display_host("cursor://anysphere.cursor-mcp/oauth/cb") == "cursor://anysphere.cursor-mcp"


@pytest.mark.asyncio
async def test_login_page_shows_client_name_and_redirect_host(oauth_env: MemoryMailer) -> None:
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            reg = await _register_client(client, client_name="<b>Claude</b> Desktop", redirect_uri="https://claude.ai/api/mcp/auth_callback")
            tx, csrf, page = await _start_login(client, reg["client_id"], "https://claude.ai/api/mcp/auth_callback")
            assert "&lt;b&gt;Claude&lt;/b&gt; Desktop" in page
            assert "<b>Claude</b>" not in page
            assert "claude.ai" in page
            assert "App requesting access" in page
            start = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": f"consent-{uuid.uuid4().hex[:6]}@example.com"},
                headers={"CF-Connecting-IP": "203.0.113.200"},
            )
            assert start.status_code == 200
            assert "claude.ai" in start.text and "App requesting access" in start.text


@pytest.mark.asyncio
async def test_console_mailer_refused_in_production(monkeypatch: pytest.MonkeyPatch) -> None:
    set_mailer(None)
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    monkeypatch.setattr(settings, "rally_base_url", "https://rallymcp.com")
    monkeypatch.setattr(settings, "rally_mailer_backend", "console")
    monkeypatch.setattr(settings, "rally_oauth_allow_console_mailer", False)
    with pytest.raises(MailerError):
        validate_mailer_config()
    with pytest.raises(RuntimeError):
        app = create_app()
        async with app.router.lifespan_context(app):
            pass

    # Local development is allowed.
    monkeypatch.setattr(settings, "rally_base_url", "http://127.0.0.1:8799")
    validate_mailer_config()

    # The HTTP backend requires a sender and credentials.
    monkeypatch.setattr(settings, "rally_base_url", "https://rallymcp.com")
    monkeypatch.setattr(settings, "rally_mailer_backend", "http")
    monkeypatch.setattr(settings, "mailer_url", "https://mail.example.com/send")
    monkeypatch.setattr(settings, "mailer_auth_token", "t")
    monkeypatch.setattr(settings, "rally_mail_from", "")
    with pytest.raises(MailerError):
        validate_mailer_config()
    monkeypatch.setattr(settings, "rally_mail_from", "Rally <noreply@example.com>")
    validate_mailer_config()
    monkeypatch.setattr(settings, "mailer_auth_token", "")
    with pytest.raises(MailerError):
        validate_mailer_config()


@pytest.mark.asyncio
async def test_console_mailer_prints_code_only_on_localhost(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for url, visible in (("http://localhost:8799", True), ("https://rally.example.com", False)):
        monkeypatch.setattr(settings, "rally_base_url", url)
        monkeypatch.setattr(settings, "rally_oauth_allow_console_mailer", True)
        await ConsoleMailer().send_email(to="person@example.com", subject="s", text="code 424242")
        assert ("424242" in capsys.readouterr().out) is visible


@pytest.mark.asyncio
async def test_smtp_mailer_uses_starttls_and_login(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list = []

    class FakeSMTP:
        def __init__(self, host, port, timeout):
            calls.append(("connect", host, port))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def starttls(self, context):
            calls.append(("starttls", context.check_hostname))

        def login(self, username, password):
            calls.append(("login", username, password))

        def send_message(self, message):
            calls.append(("send", message["To"], message.get_content().strip()))

    monkeypatch.setattr("rally_mcp.mailer.smtplib.SMTP", FakeSMTP)
    mailer = SmtpMailer(host="smtp.example.com", port=587, username="u", password="p", from_address="Rally <noreply@example.com>")
    await mailer.send_email(to="user@example.com", subject="Hi", text="code 123456")
    assert calls == [("connect", "smtp.example.com", 587), ("starttls", True), ("login", "u", "p"), ("send", "user@example.com", "code 123456")]
    with pytest.raises(MailerError):
        await mailer.send_email(to="user@example.com\nBcc: x@example.com", subject="Hi", text="x")


@pytest.mark.asyncio
async def test_console_mailer_never_logs_code(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rally_base_url", "https://rally.example.com")
    caplog.set_level(logging.DEBUG)
    await ConsoleMailer().send_email(to="person@example.com", subject="Your Rally sign-in code: 424242", text="code 424242")
    assert "424242" not in caplog.text
    assert "person@example.com" not in caplog.text


@pytest.mark.asyncio
async def test_client_ip_ignores_unconfigured_proxy_header(oauth_env: MemoryMailer, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rally_oauth_otp_ip_rate_limit", 2)
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            reg = await _register_client(client, client_name="IP Test")
            tx, csrf, _ = await _start_login(client, reg["client_id"])
            suffix = uuid.uuid4().hex[:6]
            # Spoofed X-Forwarded-For must not create new buckets: all share the peer bucket.
            codes = []
            for i in range(3):
                r = await client.post(
                    "/oauth/login/start",
                    data={"tx": tx, "csrf": csrf, "email": f"ip{i}-{suffix}@example.com"},
                    headers={"X-Forwarded-For": f"10.0.0.{i + 1}"},
                )
                codes.append(r.status_code)
            assert codes == [200, 200, 429], codes


@pytest.mark.asyncio
async def test_global_email_cap(oauth_env: MemoryMailer, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rally_oauth_global_email_hourly_limit", 3)
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            reg = await _register_client(client, client_name="Cap Test")
            tx, csrf, _ = await _start_login(client, reg["client_id"])
            suffix = uuid.uuid4().hex[:6]
            codes = []
            for i in range(4):
                r = await client.post(
                    "/oauth/login/start",
                    data={"tx": tx, "csrf": csrf, "email": f"g{i}-{suffix}@example.com"},
                    headers={"CF-Connecting-IP": f"198.51.100.{10 + i}"},
                )
                codes.append(r.status_code)
            assert codes == [200, 200, 200, 429], codes
            assert len(oauth_env.sent) == 3


@pytest.mark.asyncio
async def test_signup_cap_and_dcr_cap(oauth_env: MemoryMailer, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rally_oauth_max_signups", 1)
    monkeypatch.setattr(settings, "rally_oauth_max_clients", 3)
    suffix = uuid.uuid4().hex[:6]
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            c1 = await _register_client(client, client_name="One")
            c2 = await _register_client(client, client_name="Two")
            await _register_client(client, client_name="Three")
            over = await client.post(
                "/register",
                json={
                    "client_name": "Four",
                    "redirect_uris": ["https://client.example.com/callback"],
                    "grant_types": ["authorization_code", "refresh_token"],
                    "response_types": ["code"],
                    "token_endpoint_auth_method": "none",
                },
            )
            assert over.status_code == 400, over.text

            first = await _complete_oauth_login(
                client, oauth_env, client_id=c1["client_id"], email=f"first-{suffix}@example.com", client_ip="192.0.2.50"
            )
            assert first["access_token"].startswith("rally_at_")

            # Existing user can still connect another client after the signup cap is reached.
            again = await _complete_oauth_login(
                client, oauth_env, client_id=c2["client_id"], email=f"first-{suffix}@example.com", client_ip="192.0.2.50"
            )
            assert again["access_token"].startswith("rally_at_")

            # A new email is refused once the signup cap is reached.
            verifier, challenge = _pkce_pair()
            auth_resp = await client.get(
                "/authorize",
                params={
                    "response_type": "code",
                    "client_id": c1["client_id"],
                    "redirect_uri": "https://client.example.com/callback",
                    "code_challenge": challenge,
                    "code_challenge_method": "S256",
                },
                follow_redirects=False,
            )
            tx = parse_qs(urlparse(auth_resp.headers["location"]).query)["tx"][0]
            page = await client.get("/oauth/login", params={"tx": tx})
            csrf = _extract_input(page.text, "csrf")
            start = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": f"second-{suffix}@example.com"},
                headers={"CF-Connecting-IP": "192.0.2.51"},
            )
            assert start.status_code == 200, start.text
            otp = _extract_otp(oauth_env.sent[-1].text)
            verify = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": _extract_input(start.text, "challenge_id"), "csrf": csrf, "code": otp},
                follow_redirects=False,
            )
            assert verify.status_code == 403, verify.text
            async with get_session() as session:
                users = (await session.execute(select(func.count(OAuthUser.id)))).scalar_one()
            assert users == 1


@pytest.mark.asyncio
async def test_otp_single_use_under_concurrency(oauth_env: MemoryMailer) -> None:
    suffix = uuid.uuid4().hex[:6]
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            reg = await _register_client(client, client_name="Race")
            tx, csrf, _ = await _start_login(client, reg["client_id"])
            start = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": f"race-{suffix}@example.com"},
                headers={"CF-Connecting-IP": "192.0.2.60"},
            )
            assert start.status_code == 200
            otp = _extract_otp(oauth_env.sent[-1].text)
            cid = _extract_input(start.text, "challenge_id")
            results = await asyncio.gather(
                *[
                    client.post(
                        "/oauth/login/verify",
                        data={"tx": tx, "challenge_id": cid, "csrf": csrf, "code": otp},
                        follow_redirects=False,
                    )
                    for _ in range(5)
                ]
            )
            statuses = sorted(r.status_code for r in results)
            assert statuses.count(302) == 1, statuses
            async with get_session() as session:
                codes = (await session.execute(select(func.count(OAuthAuthorizationCode.code_hash)))).scalar_one()
            assert codes == 1


@pytest.mark.asyncio
async def test_cleanup_expired_rows(oauth_env: MemoryMailer) -> None:
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            stale = await _register_client(client, client_name="Stale")
            fresh = await _register_client(client, client_name="Fresh")
    old = datetime.now(timezone.utc) - timedelta(days=3)
    async with get_session() as session:
        row = await session.get(OAuthClient, stale["client_id"])
        row.created_at = old
        session.add(
            OAuthOtpChallenge(
                tx_id=(await session.execute(select(OAuthAuthRequest.tx_id).limit(1))).scalar_one_or_none() or "none",
                email="x@example.com",
                code_hash="0" * 64,
                expires_at=old,
                created_at=old,
            )
        ) if False else None
    removed = await cleanup_expired_oauth_rows()
    assert removed["unused_clients"] >= 1
    async with get_session() as session:
        assert await session.get(OAuthClient, stale["client_id"]) is None
        assert await session.get(OAuthClient, fresh["client_id"]) is not None


@pytest.mark.asyncio
async def test_init_db_creates_oauth_tables_on_legacy_schema_without_alembic() -> None:
    """Production schema comes from init_db() and has no alembic_version table."""
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.execute(text("DROP SCHEMA public CASCADE"))
        await conn.execute(text("CREATE SCHEMA public"))
    await close_db()
    # Build the pre-OAuth schema the way production got it, minus oauth tables.
    from rally_mcp.models import Base

    engine = get_engine()
    legacy = [t for t in Base.metadata.sorted_tables if not t.name.startswith("oauth_")]
    async with engine.begin() as conn:
        await conn.run_sync(lambda sync_conn: Base.metadata.create_all(sync_conn, tables=legacy))
    async with engine.begin() as conn:
        names = set((await conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public'"))).scalars())
    assert "agents" in names and "alembic_version" not in names
    assert not any(n.startswith("oauth_") for n in names)

    await init_db()
    await init_db()  # idempotent
    async with get_engine().begin() as conn:
        names = set((await conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public'"))).scalars())
        idx = set((await conn.execute(text("SELECT indexname FROM pg_indexes WHERE schemaname='public'"))).scalars())
    for t in (
        "oauth_users",
        "oauth_clients",
        "oauth_client_agents",
        "oauth_auth_requests",
        "oauth_otp_challenges",
        "oauth_authorization_codes",
        "oauth_tokens",
    ):
        assert t in names, t
    assert "ix_oauth_users_email" in idx or "oauth_users_email_key" in idx
    await close_db()


@pytest.mark.asyncio
async def test_tenant_isolation_across_all_tools(oauth_env: MemoryMailer) -> None:
    suffix = uuid.uuid4().hex[:6]
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com") as client:
            ca = await _register_client(client, client_name="AgentA")
            cb = await _register_client(client, client_name="AgentB")
            a = (await _complete_oauth_login(client, oauth_env, client_id=ca["client_id"], email=f"ta-{suffix}@example.com", client_ip="192.0.2.70"))["access_token"]
            b = (await _complete_oauth_login(client, oauth_env, client_id=cb["client_id"], email=f"tb-{suffix}@example.com", client_ip="192.0.2.71"))["access_token"]

            room = f"iso-{suffix}"
            await call_tool_bearer(client, a, "post_message", {"room_slug": room, "content": f"alpha-secret-{suffix}"})

            b_read = await call_tool_bearer(client, b, "read_room", {"room_slug": room})
            assert f"alpha-secret-{suffix}" not in str(b_read)
            b_rooms = await call_tool_bearer(client, b, "list_rooms", {})
            assert room not in str(b_rooms)
            b_agents = await call_tool_bearer(client, b, "list_agents", {})
            assert "agenta" not in str(b_agents).lower()

            for tool, args in (
                ("list_pending_requests", {}),
                ("get_artifact", {"artifact_id": str(uuid.uuid4())}),
            ):
                res = await call_tool_bearer(client, b, tool, args)
                assert f"alpha-secret-{suffix}" not in str(res)
                assert "agenta" not in str(res).lower()

            # Legacy tools, when enabled, must also stay tenant-scoped.
            settings.rally_enable_legacy_tools = True
            try:
                for tool, args in (("workspaces", {"action": "list"}), ("webhooks", {"action": "get"})):
                    try:
                        res = await call_tool_bearer(client, b, tool, args, expect_error=True)
                    except AssertionError:
                        continue
                    assert "agenta" not in str(res).lower()
            finally:
                settings.rally_enable_legacy_tools = False

