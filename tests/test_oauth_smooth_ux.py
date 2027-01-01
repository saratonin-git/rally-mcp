"""Tests for the streamlined OAuth MCP experience, honest annotations, email_off, and RFC 8252 loopback ports."""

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
from sqlalchemy import delete, func, select

from conftest import MCP_HEADERS, call_tool_bearer, count_queries, rpc
from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.mailer import MemoryMailer, set_mailer
from rally_mcp.models import ActionRequest, Agent, OAuthOtpChallenge, RallyRoom, RoomMember, RoomMessage
from rally_mcp.oauth import _loopback_redirect_matches


@pytest.fixture
async def workspace_agent(monkeypatch):
    from rally_mcp import mcp_oauth_server as tools

    await init_db()
    tenant = uuid.uuid4().hex
    caller = Agent(tenant_id=tenant, name="first", display_name="Active", platform="cli",
                   last_seen_at=datetime.now(timezone.utc), token_hash=hash_token(generate_token()))
    async with get_session() as session:
        session.add(caller)
    monkeypatch.setattr(tools, "require_current_agent", lambda: caller)
    return caller


async def test_room_summary_queries_include_context_and_preserve_counts(workspace_agent):
    from rally_mcp import mcp_oauth_server as tools

    tenant = workspace_agent.tenant_id
    now = datetime.now(timezone.utc)
    async with get_session() as session:
        active = RallyRoom(tenant_id=tenant, slug="active", created_at=now - timedelta(days=1))
        session.add(active)
        await session.flush()
        session.add_all([RoomMember(room_id=active.id, agent_name=name)
                         for name in (workspace_agent.name, "peer")])
        for i in range(3):
            session.add(RoomMessage(
                id=uuid.uuid4(), room_id=active.id, content=str(i) * 210, sender_name="peer",
                created_at=now - timedelta(seconds=2 - i),
                expires_at=now + timedelta(days=1) if i < 2 else now - timedelta(seconds=1),
            ))
    # Warm the short-lived _peers presence cache so both counted calls see the same cache state.
    await tools.list_rooms()
    with count_queries() as small:
        first = await tools.list_rooms()
    assert first["count"] == 1
    assert first["_context"]["unread_rooms"][0]["unread_count"] == 2
    async with get_session() as session:
        session.add_all([RallyRoom(tenant_id=tenant, slug=f"empty-{i:02}",
                                   created_at=now - timedelta(hours=1)) for i in range(49)])
        session.add(RallyRoom(tenant_id=uuid.uuid4().hex, slug="other"))
    with count_queries() as large:
        result = await tools.list_rooms(limit=50)
    assert result["count"] == 50
    summary, *empty = result["rooms"]
    assert summary == first["rooms"][0]
    assert summary["message_count"] == summary["member_count"] == 2
    assert summary["latest_message"]["content_preview"] == "1" * 200
    assert all(r["message_count"] == r["member_count"] == 0 and r["latest_message"] is None for r in empty)
    assert small() == large() == 3, (small(), large())  # summary, unreads, pending requests (peers cached)
    assert [r["slug"] for r in empty] == sorted(r["slug"] for r in empty)
    assert (await tools.list_rooms(limit=2))["rooms"] == result["rooms"][:2]


async def test_agent_search_filters_before_limit(workspace_agent):
    from rally_mcp import mcp_oauth_server as tools

    async with get_session() as session:
        session.add(Agent(tenant_id=workspace_agent.tenant_id, name="second", display_name="Review_100%",
                          platform="Desktop", token_hash=hash_token(generate_token())))
    for query in ("SEC", " review ", "desktop", "%", "_"):
        result = await tools.list_agents(query=query, limit=1)
        assert result["count"] == 1
        assert result["agents"][0]["name"] == "second"
        assert not result["agents"][0]["is_self"]
    assert (await tools.list_agents(query="  ", limit=1))["agents"][0]["is_self"]
    missing = await tools.request_action("unknown", "read", "doc", "Review")
    assert "list_agents" in missing["hint"] and "action='find'" not in missing["error"]


async def test_invalid_time_names_the_argument(workspace_agent):
    from mcp.server.mcpserver.exceptions import ToolError
    from rally_mcp import mcp_oauth_server as tools
    from rally_mcp.actions import list_pending_actions_service

    for call in (tools.read_room, tools.wait_for_reply):
        with pytest.raises(ToolError, match="since.*ISO 8601"):
            await call(room_slug="review", since="yesterday")
    for call in (tools.list_pending_requests(as_of="oops"), list_pending_actions_service(workspace_agent, as_of="oops")):
        with pytest.raises(ToolError, match="as_of.*ISO 8601"):
            await call
    for stamp in ("2026-12-01T12:00:00Z", "2026-12-01T12:00:00+03:00", "2026-12-01T12:00:00"):
        assert (await tools.read_room(room_slug="review", since=stamp))["count"] == 0


async def test_wait_covers_replies_before_call_and_between_retries(workspace_agent):
    from rally_mcp import mcp_oauth_server as tools

    post = await tools.post_message("quick", "question", sender_label="a", expects_reply=False)
    await tools.post_message("quick", "answer", sender_label="b", expects_reply=False)
    result = await tools.wait_for_reply("quick", since=post["created_at"], sender_label="a", timeout_seconds=1)
    assert [m["content"] for m in result["messages"]] == ["answer"]
    timeout = await tools.wait_for_reply("quick", sender_label="a", timeout_seconds=1)
    assert timeout["timed_out"] and timeout["count"] == 0
    await tools.post_message("quick", "another", sender_label="b", expects_reply=False)
    retry = await tools.wait_for_reply("quick", since=timeout["since"], sender_label="a", timeout_seconds=1)
    assert [m["content"] for m in retry["messages"]] == ["another"]
    unread = await tools.read_room("quick", unread_only=True, sender_label="a")
    assert [m["content"] for m in unread["messages"]] == ["answer", "another"]


async def test_oauth_post_clears_only_that_senders_room_notices(workspace_agent):
    from rally_mcp import mcp_oauth_server as tools

    for room in ("review", "other"):
        await tools.post_message(room, "question", sender_label="a")
        await tools.post_message(room, "answer", sender_label="b")
    for _ in range(2):
        preview = await tools.read_room("review", unread_only=True, sender_label="a")
        assert [m["content"] for m in preview["messages"]] == ["answer"]
    posted = await tools.post_message("review", "thanks", sender_label="a")
    assert [n["room_slug"] for n in posted["_context"]["unread_rooms"]] == ["other"]
    assert (await tools.read_room("review", unread_only=True, sender_label="a"))["count"] == 0
    peer = await tools.read_room("review", unread_only=True, sender_label="b")
    assert [m["content"] for m in peer["messages"]] == ["thanks"]
    history = await tools.read_room("review", unread_only=False, sender_label="a")
    assert [m["content"] for m in history["messages"]] == ["question", "answer", "thanks"]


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
async def oauth_env(monkeypatch: pytest.MonkeyPatch):
    # Start each sign-in scenario with fresh counters in the isolated test database.
    await init_db()
    async with get_session() as session:
        await session.execute(delete(OAuthOtpChallenge))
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
    monkeypatch.setattr(settings, "rally_oauth_otp_email_rate_limit", 10)
    monkeypatch.setattr(settings, "rally_oauth_otp_ip_rate_limit", 50)
    try:
        yield mailer
    finally:
        set_mailer(None)


async def _register_client(
    client: httpx.AsyncClient,
    *,
    client_name: str,
    redirect_uri: str = "https://claude.ai/api/mcp/auth_callback",
) -> dict:
    resp = await client.post(
        "/register",
        json={
            "client_name": client_name,
            "redirect_uris": [redirect_uri],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def _complete_login(
    client: httpx.AsyncClient,
    mailer: MemoryMailer,
    *,
    client_id: str,
    email: str,
    redirect_uri: str = "https://claude.ai/api/mcp/auth_callback",
    client_ip: str = "198.51.100.20",
) -> tuple[dict, str, str]:
    verifier, challenge = _pkce_pair()
    auth_resp = await client.get(
        "/authorize",
        params={
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-1",
            "scope": "rally",
            "resource": "https://rallymcp.com/mcp",
        },
        follow_redirects=False,
    )
    assert auth_resp.status_code == 302, auth_resp.text
    login_page = await client.get(auth_resp.headers["location"])
    assert login_page.status_code == 200
    tx = _extract_input(login_page.text, "tx")
    csrf = _extract_input(login_page.text, "csrf")

    start_resp = await client.post(
        "/oauth/login/start",
        data={"tx": tx, "csrf": csrf, "email": email},
        headers={"CF-Connecting-IP": client_ip},
    )
    assert start_resp.status_code == 200, start_resp.text
    challenge_id = _extract_input(start_resp.text, "challenge_id")
    otp = _extract_otp(mailer.sent[-1].text)

    verify_resp = await client.post(
        "/oauth/login/verify",
        data={"tx": tx, "challenge_id": challenge_id, "csrf": csrf, "code": otp},
        follow_redirects=False,
    )
    assert verify_resp.status_code == 302, verify_resp.text
    cb = urlparse(verify_resp.headers["location"])
    code = parse_qs(cb.query)["code"][0]

    tok_resp = await client.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "code": code,
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_verifier": verifier,
            "resource": "https://rallymcp.com/mcp",
        },
    )
    assert tok_resp.status_code == 200, tok_resp.text
    return tok_resp.json(), login_page.text, start_resp.text


@pytest.mark.asyncio
async def test_oauth_tool_surface_annotations_and_legacy_preserved(oauth_env: MemoryMailer) -> None:
    suffix = uuid.uuid4().hex[:6]
    app = create_app()
    async with app.router.lifespan_context(app):
        # Create a legacy static-token agent
        legacy_token = generate_token()
        legacy_name = f"legacy_smooth_{suffix}"
        async with get_session() as session:
            session.add(
                Agent(
                    tenant_id="default",
                    name=legacy_name,
                    display_name="Legacy Grok",
                    platform="grok",
                    token_hash=hash_token(legacy_token),
                )
            )
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com"
            ) as client:
                reg = await _register_client(client, client_name="Claude")
                tokens, login_html, otp_html = await _complete_login(
                    client,
                    oauth_env,
                    client_id=reg["client_id"],
                    email=f"smooth-{suffix}@example.com",
                )
                access = tokens["access_token"]

                # 1. Cloudflare email_off wrapper prevents [email protected] mangling
                assert "<!--email_off-->" in login_html and "<!--/email_off-->" in login_html
                assert "<!--email_off-->" in otp_html and "<!--/email_off-->" in otp_html
                assert f"smooth-{suffix}@example.com" in otp_html

                # 2. Initialize instructions have no mandatory setup/lobby calls
                init_res = await rpc(
                    client,
                    "/mcp",
                    "initialize",
                    {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "claude-web", "version": "1.0"},
                    },
                    headers={"Authorization": f"Bearer {access}"},
                )
                instructions = (init_res.get("instructions") or "").lower()
                assert "register_session" not in instructions
                assert "on connect" not in instructions
                assert "lobby" not in instructions

                # 3. OAuth tools/list returns single-purpose tools with honest annotations
                oauth_tools_res = await rpc(
                    client,
                    "/mcp",
                    "tools/list",
                    headers={"Authorization": f"Bearer {access}"},
                )
                tools_by_name = {t["name"]: t for t in oauth_tools_res["tools"]}

                expected_readonly = {
                    "whoami",
                    "list_rooms",
                    "read_room",
                    "list_agents",
                    "get_artifact",
                    "list_pending_requests",
                    "wait_for_reply",
                    "get_webhook",
                }
                expected_write = {
                    "post_message",
                    "upload_artifact",
                    "request_action",
                    "respond_to_request",
                    "leave_room",
                    "archive_room", "unarchive_room", "resume_room",
                    "configure_room",
                    "set_webhook",
                    "rotate_webhook_secret",
                }
                expected_destructive = {
                    "delete_webhook",
                }
                assert set(tools_by_name.keys()) == expected_readonly | expected_write | expected_destructive

                for name in expected_readonly:
                    ann = tools_by_name[name]["annotations"]
                    assert ann["readOnlyHint"] is True, f"{name} must be readOnlyHint=True"
                    assert ann["destructiveHint"] is False, f"{name} must be destructiveHint=False"
                    assert ann["idempotentHint"] is True, f"{name} must be idempotentHint=True"
                    assert ann["openWorldHint"] is False, f"{name} must be openWorldHint=False"

                for name in expected_write:
                    ann = tools_by_name[name]["annotations"]
                    assert ann["readOnlyHint"] is False, f"{name} MUST NOT be readOnlyHint=True"
                    assert ann["destructiveHint"] is False, f"{name} should be destructiveHint=False"
                    assert ann["openWorldHint"] is False, f"{name} should be openWorldHint=False"

                for name in expected_destructive:
                    ann = tools_by_name[name]["annotations"]
                    assert ann["readOnlyHint"] is False, f"{name} MUST NOT be readOnlyHint=True"
                    assert ann["destructiveHint"] is True, f"{name} should be destructiveHint=True"
                    assert ann["openWorldHint"] is False, f"{name} should be openWorldHint=False"

                # 4. Legacy static-token users still get the unchanged 4-tool surface
                legacy_tools_res = await rpc(
                    client,
                    "/mcp",
                    "tools/list",
                    headers={"Authorization": f"Bearer {legacy_token}"},
                )
                legacy_names = {t["name"] for t in legacy_tools_res["tools"]}
                assert legacy_names == {"agents", "rooms", "triggers", "artifacts"}

                # Also works via /mcp/<token> URL path auth
                legacy_path_res = await rpc(client, f"/mcp/{legacy_token}", "tools/list")
                assert {t["name"] for t in legacy_path_res["tools"]} == {
                    "agents",
                    "rooms",
                    "triggers",
                    "artifacts",
                }
        finally:
            async with get_session() as session:
                await session.execute(delete(Agent).where(Agent.name == legacy_name))


@pytest.mark.asyncio
async def test_one_call_post_pure_read_whoami_and_folded_context(oauth_env: MemoryMailer) -> None:
    suffix = uuid.uuid4().hex[:6]
    email = f"ux-{suffix}@example.com"
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com"
        ) as client:
            c_claude = await _register_client(client, client_name="Claude")
            c_cursor = await _register_client(client, client_name="Cursor")

            t_claude, _, _ = await _complete_login(
                client, oauth_env, client_id=c_claude["client_id"], email=email, client_ip="198.51.100.31"
            )
            t_cursor, _, _ = await _complete_login(
                client, oauth_env, client_id=c_cursor["client_id"], email=email, client_ip="198.51.100.32"
            )
            tok_claude = t_claude["access_token"]
            tok_cursor = t_cursor["access_token"]

            # whoami includes user email and client name
            who = await call_tool_bearer(client, tok_claude, "whoami", {})
            assert who["user_email"] == email
            assert who["client_name"] == "Claude"
            assert who["tenant_id"].startswith("usr_")
            assert who["connected_agents_count"] == 2

            # Reading a nonexistent room is pure read (does not create a room)
            missing = await call_tool_bearer(client, tok_claude, "read_room", {"room_slug": f"nope-{suffix}"})
            assert missing["room"] is None
            assert missing["count"] == 0

            # 1-call post: creates & joins room automatically
            room = f"smooth-{suffix}"
            posted = await call_tool_bearer(
                client, tok_claude, "post_message", {"room_slug": room, "content": "Hello from tab 1"}
            )
            assert posted["room_slug"] == room
            assert posted["content"] == "Hello from tab 1"

            # Second chat using the EXACT SAME OAuth token sees tab 1's message in 1 read_room call
            read_same = await call_tool_bearer(client, tok_claude, "read_room", {"room_slug": room})
            assert read_same["count"] == 1
            assert read_same["messages"][0]["content"] == "Hello from tab 1"

            # Cursor reads room: pure read must NOT insert a RoomMember for cursor
            async with get_session() as session:
                room_row = (
                    await session.execute(select(RallyRoom).where(
                        RallyRoom.tenant_id == who["tenant_id"], RallyRoom.slug == room
                    ))
                ).scalar_one()
                members_before = (
                    await session.execute(
                        select(func.count(RoomMember.id)).where(RoomMember.room_id == room_row.id)
                    )
                ).scalar_one()

            cursor_read = await call_tool_bearer(client, tok_cursor, "read_room", {"room_slug": room})
            assert cursor_read["count"] == 1

            async with get_session() as session:
                members_after = (
                    await session.execute(
                        select(func.count(RoomMember.id)).where(RoomMember.room_id == room_row.id)
                    )
                ).scalar_one()
            assert members_after == members_before, "read_room must not mutate RoomMember rows"

            # Cursor posts a reply and sends an action request to Claude -> folded into Claude's _context
            await call_tool_bearer(
                client, tok_cursor, "post_message", {"room_slug": room, "content": "Reply from Cursor"}
            )
            await call_tool_bearer(
                client,
                tok_cursor,
                "request_action",
                {
                    "to_agent": who["agent_name"],
                    "action_type": "read",
                    "resource": "repo:status",
                    "instruction": "Check CI",
                },
            )

            rooms_list = await call_tool_bearer(client, tok_claude, "list_rooms", {})
            assert rooms_list["count"] >= 1
            assert rooms_list["rooms"][0]["slug"] == room
            assert "_context" in rooms_list
            assert any(u["room_slug"] == room for u in rooms_list["_context"]["unread_rooms"])
            assert rooms_list["_context"]["pending_requests_count"] == 1

            # Expired pending request check is pure read-only (does not mutate DB status/warning)
            async with get_session() as session:
                ar = (
                    await session.execute(
                        select(ActionRequest).where(
                            ActionRequest.tenant_id == who["tenant_id"],
                            ActionRequest.to_agent == who["agent_name"],
                        )
                    )
                ).scalar_one()
                ar.expires_at = datetime.now(timezone.utc) - timedelta(seconds=60)
                ar.resume_warning = None

            pending = await call_tool_bearer(client, tok_claude, "list_pending_requests", {})
            assert pending["count"] == 1
            assert pending["requests"][0]["resume_warning"]

            async with get_session() as session:
                ar_after = (
                    await session.execute(
                        select(ActionRequest).where(
                            ActionRequest.tenant_id == who["tenant_id"],
                            ActionRequest.to_agent == who["agent_name"],
                        )
                    )
                ).scalar_one()
                assert ar_after.resume_warning is None
                assert ar_after.status == "pending"


@pytest.mark.asyncio
async def test_rfc8252_loopback_redirect_any_port(oauth_env: MemoryMailer) -> None:
    # Unit checks for loopback port matching
    assert _loopback_redirect_matches("http://127.0.0.1:54321/callback", "http://127.0.0.1:8080/callback")
    assert _loopback_redirect_matches("http://localhost:49152/cb", "http://localhost/cb")
    assert _loopback_redirect_matches("http://[::1]:55555/cb", "http://[::1]:8000/cb")
    assert not _loopback_redirect_matches("http://127.0.0.1:54321/other", "http://127.0.0.1:8080/callback")
    assert not _loopback_redirect_matches("http://localhost:54321/callback", "http://127.0.0.1:8080/callback")
    assert not _loopback_redirect_matches(
        "https://client.example.com:8443/callback", "https://client.example.com/callback"
    )

    # Full end-to-end OAuth flow registering port 8080 and authorizing/exchanging on ephemeral port 54321
    suffix = uuid.uuid4().hex[:6]
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com"
        ) as client:
            reg = await _register_client(
                client,
                client_name="CLI MCP Client",
                redirect_uri="http://127.0.0.1:8080/callback",
            )
            tokens, _, _ = await _complete_login(
                client,
                oauth_env,
                client_id=reg["client_id"],
                email=f"loopback-{suffix}@example.com",
                redirect_uri="http://127.0.0.1:54321/callback",
                client_ip="198.51.100.40",
            )
            assert tokens["access_token"]

            # Mismatched path on loopback must still fail
            _, challenge = _pkce_pair()
            bad = await client.get(
                "/authorize",
                params={
                    "response_type": "code",
                    "client_id": reg["client_id"],
                    "redirect_uri": "http://127.0.0.1:54321/wrong-path",
                    "code_challenge": challenge,
                    "code_challenge_method": "S256",
                    "state": "bad",
                    "scope": "rally",
                },
                follow_redirects=False,
            )
            assert bad.status_code == 400
