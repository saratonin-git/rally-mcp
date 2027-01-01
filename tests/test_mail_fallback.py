"""Resend fallback to the relay, and no server-wide sign-in email cap by default."""

from __future__ import annotations

import logging

import httpx
import pytest

from rally_mcp import mailer
from rally_mcp.config import settings
from rally_mcp.mailer import FallbackMailer, HttpMailer, MailerError, MemoryMailer, ResendMailer


def _resend(handler) -> ResendMailer:
    return ResendMailer(
        api_key="re_test",
        from_address="Rally <noreply@rallymcp.com>",
        transport=httpx.MockTransport(handler),
    )


def _relay(handler) -> HttpMailer:
    return HttpMailer(
        url="http://relay.test/send",
        token="relay-token",
        from_address="Rally <noreply@example.net>",
        transport=httpx.MockTransport(handler),
    )


def test_default_has_no_server_wide_email_cap() -> None:
    assert type(settings).model_fields["rally_oauth_global_email_hourly_limit"].default == 0


async def test_resend_success_does_not_use_fallback() -> None:
    fallback = MemoryMailer()
    primary = _resend(lambda request: httpx.Response(200, json={"id": "ok"}))
    await FallbackMailer(primary, fallback, primary_name="resend", fallback_name="http").send_email(
        to="person@example.com", subject="s", text="t"
    )
    assert fallback.sent == []


@pytest.mark.parametrize(
    ("status", "name", "reason"),
    [
        (429, "daily_quota_exceeded", "daily_quota_exceeded"),
        (429, "monthly_quota_exceeded", "monthly_quota_exceeded"),
        (429, "rate_limit_exceeded", "rate_limited"),
        (500, "application_error", "http_500"),
        (401, "restricted_api_key", "http_401"),
    ],
)
async def test_resend_failure_falls_back_and_logs(caplog, status, name, reason) -> None:
    seen: list[dict] = []

    def relay_handler(request: httpx.Request) -> httpx.Response:
        import json

        seen.append(json.loads(request.content))
        return httpx.Response(200, json={"ok": True})

    primary = _resend(lambda request: httpx.Response(status, json={"name": name, "message": "nope"}))
    wrapper = FallbackMailer(primary, _relay(relay_handler), primary_name="resend", fallback_name="http")
    with caplog.at_level(logging.ERROR, logger="rally_mcp.mailer"):
        await wrapper.send_email(to="person@example.com", subject="Your code", text="code 123456")
    assert len(seen) == 1
    assert seen[0]["from"] == "Rally <noreply@example.net>"
    assert seen[0]["to"] == ["person@example.com"]
    logged = "\n".join(r.getMessage() for r in caplog.records)
    assert "RALLY_MAIL_FALLBACK outcome=sent" in logged
    assert f"reason={reason}" in logged
    assert "123456" not in logged
    assert "person@example.com" not in logged


async def test_resend_network_error_falls_back() -> None:
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=request)

    fallback = MemoryMailer()
    wrapper = FallbackMailer(_resend(boom), fallback, primary_name="resend", fallback_name="http")
    await wrapper.send_email(to="person@example.com", subject="s", text="t")
    assert len(fallback.sent) == 1


async def test_both_fail_raises_and_logs(caplog) -> None:
    primary = _resend(lambda request: httpx.Response(429, json={"name": "daily_quota_exceeded"}))
    relay = _relay(lambda request: httpx.Response(502, json={"ok": False}))
    wrapper = FallbackMailer(primary, relay, primary_name="resend", fallback_name="http")
    with caplog.at_level(logging.ERROR, logger="rally_mcp.mailer"):
        with pytest.raises(MailerError):
            await wrapper.send_email(to="person@example.com", subject="s", text="t")
    assert "RALLY_MAIL_FALLBACK outcome=failed" in caplog.text


async def test_force_fail_flag_uses_fallback(monkeypatch) -> None:
    monkeypatch.setattr(settings, "rally_resend_force_fail", True)
    fallback = MemoryMailer()
    primary = _resend(lambda request: httpx.Response(200, json={"id": "ok"}))
    await FallbackMailer(primary, fallback, primary_name="resend", fallback_name="http").send_email(
        to="person@example.com", subject="s", text="t"
    )
    assert len(fallback.sent) == 1


def test_get_mailer_wraps_resend_when_fallback_configured(monkeypatch) -> None:
    monkeypatch.setattr(mailer, "_mailer_override", None)
    monkeypatch.setattr(settings, "rally_mailer_backend", "resend")
    monkeypatch.setattr(settings, "resend_api_key", "re_test")
    monkeypatch.setattr(settings, "rally_mail_from", "Rally <noreply@rallymcp.com>")
    monkeypatch.setattr(settings, "rally_mail_fallback_backend", "lab_mailer")
    monkeypatch.setattr(settings, "rally_mail_fallback_from", "Rally <noreply@example.net>")
    monkeypatch.setattr(settings, "mailer_url", "http://relay.test/send")
    monkeypatch.setattr(settings, "mailer_auth_token", "token")
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    mailer.validate_mailer_config()
    built = mailer.get_mailer()
    assert isinstance(built, FallbackMailer)
    assert isinstance(built.fallback, HttpMailer)
    assert built.fallback.from_address == "Rally <noreply@example.net>"


def test_fallback_requires_relay_credentials(monkeypatch) -> None:
    monkeypatch.setattr(mailer, "_mailer_override", None)
    monkeypatch.setattr(settings, "rally_oauth_enabled", True)
    monkeypatch.setattr(settings, "rally_mailer_backend", "resend")
    monkeypatch.setattr(settings, "resend_api_key", "re_test")
    monkeypatch.setattr(settings, "rally_mail_from", "Rally <noreply@rallymcp.com>")
    monkeypatch.setattr(settings, "rally_mail_fallback_backend", "http")
    monkeypatch.setattr(settings, "rally_mail_fallback_from", "Rally <noreply@example.net>")
    monkeypatch.setattr(settings, "mailer_url", "")
    monkeypatch.setattr(settings, "mailer_auth_token", "")
    with pytest.raises(MailerError):
        mailer.validate_mailer_config()
