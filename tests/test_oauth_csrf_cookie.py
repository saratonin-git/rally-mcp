"""The OAuth sign-in forms require the CSRF token to match a cookie set on the login page."""

from __future__ import annotations

import uuid

import httpx
import pytest

from rally_mcp.app import create_app
from rally_mcp.oauth import CSRF_COOKIE_NAME
from test_oauth import _extract_input, _extract_otp, _register_client, _reset_db_pool, _start_login, oauth_env  # noqa: F401


def _cookie_header(resp: httpx.Response) -> str:
    for value in resp.headers.get_list("set-cookie"):
        if value.startswith(CSRF_COOKIE_NAME + "="):
            return value
    return ""


@pytest.mark.asyncio
async def test_login_page_sets_csrf_cookie_and_forms_require_it(oauth_env) -> None:  # noqa: F811
    app = create_app()
    suffix = uuid.uuid4().hex[:8]
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com"
        ) as client:
            reg = await _register_client(client, client_name="csrf-test")
            tx, csrf, _ = await _start_login(client, reg["client_id"], "https://client.example.com/callback")
            page = await client.get("/oauth/login", params={"tx": tx})
            header = _cookie_header(page).lower()
            assert header, page.headers.get_list("set-cookie")
            assert "httponly" in header and "secure" in header and "samesite=lax" in header and "path=/" in header
            assert client.cookies.get(CSRF_COOKIE_NAME) == csrf

            # Cross-site style POST: correct form token but no cookie.
            saved = client.cookies.get(CSRF_COOKIE_NAME)
            client.cookies.clear()
            no_cookie = await client.post(
                "/oauth/login/start", data={"tx": tx, "csrf": csrf, "email": f"c-{suffix}@example.test"}
            )
            assert no_cookie.status_code == 403, no_cookie.text

            # Cookie present but different from the form token.
            client.cookies.set(CSRF_COOKIE_NAME, "not-the-token", domain="rallymcp.com")
            wrong = await client.post(
                "/oauth/login/start", data={"tx": tx, "csrf": csrf, "email": f"c-{suffix}@example.test"}
            )
            assert wrong.status_code == 403

            # Matching cookie and form token: the code form is shown.
            client.cookies.set(CSRF_COOKIE_NAME, saved, domain="rallymcp.com")
            ok = await client.post(
                "/oauth/login/start", data={"tx": tx, "csrf": csrf, "email": f"c-{suffix}@example.test"}
            )
            assert ok.status_code == 200, ok.text
            challenge_id = _extract_input(ok.text, "challenge_id")
            otp = _extract_otp(oauth_env.sent[-1].text)

            # Verify step also requires the cookie.
            client.cookies.clear()
            verify_no_cookie = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": challenge_id, "csrf": csrf, "code": "000000"},
            )
            assert verify_no_cookie.status_code == 403, verify_no_cookie.text
            client.cookies.set(CSRF_COOKIE_NAME, saved, domain="rallymcp.com")
            done = await client.post(
                "/oauth/login/verify",
                data={"tx": tx, "challenge_id": challenge_id, "csrf": csrf, "code": otp},
                follow_redirects=False,
            )
            assert done.status_code == 302, done.text


@pytest.mark.asyncio
async def test_csrf_cookie_uses_host_prefix_behind_cloudflare_tunnel(oauth_env, _reset_db_pool) -> None:  # noqa: F811
    """Traefik reports X-Forwarded-Proto: http behind the tunnel; CF-Visitor carries the real scheme."""
    app = create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://rallymcp.com"
        ) as client:
            reg = await _register_client(client, client_name="csrf-tunnel-test")
            tx, csrf, _ = await _start_login(client, reg["client_id"], "https://client.example.com/callback")
            page = await client.get(
                "/oauth/login",
                params={"tx": tx},
                headers={"X-Forwarded-Proto": "http", "CF-Visitor": '{"scheme":"https"}'},
            )
            header = _cookie_header(page).lower()
            assert header, page.headers.get_list("set-cookie")
            assert "httponly" in header and "secure" in header and "samesite=lax" in header and "path=/" in header

            # The form POST arrives the same way; the matching __Host- cookie must be accepted.
            client.cookies.set(CSRF_COOKIE_NAME, csrf, domain="rallymcp.com")
            ok = await client.post(
                "/oauth/login/start",
                data={"tx": tx, "csrf": csrf, "email": "tunnel@example.test"},
                headers={"X-Forwarded-Proto": "http", "CF-Visitor": '{"scheme":"https"}'},
            )
            assert ok.status_code == 200, ok.text

            tx_plain, _, _ = await _start_login(client, reg["client_id"], "https://client.example.com/callback")
            plain = await client.get(
                "/oauth/login",
                params={"tx": tx_plain},
                headers={"X-Forwarded-Proto": "http"},
            )
            names = [v.split("=", 1)[0] for v in plain.headers.get_list("set-cookie")]
            assert "rally_csrf" in names and CSRF_COOKIE_NAME not in names
