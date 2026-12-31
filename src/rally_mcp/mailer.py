"""Pluggable email delivery for Rally OAuth one-time sign-in codes."""

from __future__ import annotations

import asyncio
import logging
import smtplib
import ssl
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Protocol

import httpx

from rally_mcp.config import settings

logger = logging.getLogger(__name__)


class MailerError(RuntimeError):
    """Raised when an email cannot be delivered."""


class Mailer(Protocol):
    async def send_email(self, *, to: str, subject: str, text: str) -> None:
        """Deliver a plain-text email."""


class HttpMailer:
    """Generic adapter that POSTs each email as JSON to an HTTP mail service."""

    def __init__(
        self,
        *,
        url: str,
        token: str,
        from_address: str,
        timeout: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.url = url.strip()
        self.token = token.strip()
        self.from_address = from_address.strip()
        self.timeout = timeout
        self._transport = transport

    async def send_email(self, *, to: str, subject: str, text: str) -> None:
        if not self.url or not self.token:
            raise MailerError("Mailer is not configured (MAILER_URL and MAILER_AUTH_TOKEN are required).")

        payload = {
            "from": self.from_address,
            "to": [to],
            "subject": subject,
            "text": text,
        }
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }
        try:
            async with httpx.AsyncClient(timeout=self.timeout, transport=self._transport) as client:
                resp = await client.post(self.url, json=payload, headers=headers)
        except httpx.HTTPError as exc:
            logger.warning("mail service request failed: %s", type(exc).__name__)
            raise MailerError("Failed to contact mail service.") from exc

        if resp.status_code not in (200, 201, 202):
            logger.warning("mail service returned HTTP %s", resp.status_code)
            raise MailerError(f"Mail service rejected delivery (HTTP {resp.status_code}).")


def _mask_email(addr: str) -> str:
    local, _, domain = addr.partition("@")
    return f"{local[:1]}***@{domain}" if domain else "***"


class ResendMailer:
    """Adapter for the Resend HTTP API (https://api.resend.com/emails)."""

    API_URL = "https://api.resend.com/emails"

    def __init__(
        self,
        *,
        api_key: str,
        from_address: str,
        timeout: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.api_key = api_key.strip()
        self.from_address = from_address.strip()
        self.timeout = timeout
        self._transport = transport

    async def send_email(self, *, to: str, subject: str, text: str) -> None:
        if not self.api_key:
            raise MailerError("Mailer is not configured (RESEND_API_KEY is required).")

        payload = {
            "from": self.from_address,
            "to": [to],
            "subject": subject,
            "text": text,
        }
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        try:
            async with httpx.AsyncClient(timeout=self.timeout, transport=self._transport) as client:
                resp = await client.post(self.API_URL, json=payload, headers=headers)
        except httpx.HTTPError as exc:
            logger.warning("resend request failed: %s", type(exc).__name__)
            raise MailerError("Failed to contact mail service.") from exc

        if resp.status_code not in (200, 201, 202):
            logger.warning("resend returned HTTP %s", resp.status_code)
            raise MailerError(f"Mail service rejected delivery (HTTP {resp.status_code}).")


class SmtpMailer:
    """Deliver email through any standard SMTP server."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        username: str,
        password: str,
        from_address: str,
        security: str = "starttls",
        timeout: float = 10.0,
    ) -> None:
        self.host = host.strip()
        self.port = port
        self.username = username
        self.password = password
        self.from_address = from_address.strip()
        self.security = security.strip().lower()
        self.timeout = timeout

    def _send(self, message: EmailMessage) -> None:
        if self.security == "ssl":
            client = smtplib.SMTP_SSL(
                self.host, self.port, timeout=self.timeout, context=ssl.create_default_context()
            )
        else:
            client = smtplib.SMTP(self.host, self.port, timeout=self.timeout)
        with client:
            if self.security == "starttls":
                client.starttls(context=ssl.create_default_context())
            if self.username:
                client.login(self.username, self.password)
            client.send_message(message)

    async def send_email(self, *, to: str, subject: str, text: str) -> None:
        if not self.host:
            raise MailerError("Mailer is not configured (RALLY_SMTP_HOST is required).")
        try:
            message = EmailMessage()
            message["From"] = self.from_address
            message["To"] = to
            message["Subject"] = subject
            message.set_content(text)
            await asyncio.to_thread(self._send, message)
        except (smtplib.SMTPException, OSError, ValueError) as exc:
            logger.warning("smtp delivery failed: %s", type(exc).__name__)
            raise MailerError("Failed to deliver email over SMTP.") from exc


class ConsoleMailer:
    """Development mailer that prints sign-in emails, but only when Rally runs on localhost.

    On any other base URL the message is suppressed, because it carries the one-time code.
    """

    async def send_email(self, *, to: str, subject: str, text: str) -> None:
        if _is_local_base_url():
            print(f"[rally] Sign-in email for {to}\n{text}\n", flush=True)
            return
        logger.info("ConsoleMailer: sign-in email suppressed (contents not logged) to=%s", _mask_email(to))


@dataclass(frozen=True)
class SentEmail:
    to: str
    subject: str
    text: str


class MemoryMailer:
    """In-memory mailer for automated tests."""

    def __init__(self) -> None:
        self.sent: list[SentEmail] = []

    async def send_email(self, *, to: str, subject: str, text: str) -> None:
        self.sent.append(SentEmail(to=to, subject=subject, text=text))


_mailer_override: Mailer | None = None


def set_mailer(mailer: Mailer | None) -> None:
    """Override the active mailer (primarily for tests or custom adapters)."""
    global _mailer_override
    _mailer_override = mailer


def _sender_domain(value: str) -> str:
    from email.utils import parseaddr

    _, addr = parseaddr(value or "")
    return addr.rsplit("@", 1)[1].lower() if "@" in addr else ""


def _is_local_base_url() -> bool:
    from urllib.parse import urlparse

    host = (urlparse(settings.rally_base_url).hostname or "").lower()
    return host in {"localhost", "127.0.0.1", "::1"}


def validate_mailer_config() -> None:
    """Fail fast at startup when OAuth is enabled but email delivery cannot work safely."""
    if not settings.rally_oauth_enabled:
        return
    backend = settings.rally_mailer_backend.strip().lower()
    if _mailer_override is not None:
        if isinstance(_mailer_override, ConsoleMailer) and not (
            settings.rally_oauth_allow_console_mailer or _is_local_base_url()
        ):
            raise MailerError("ConsoleMailer cannot be used for OAuth sign-in in production.")
        return
    if backend == "console":
        if settings.rally_oauth_allow_console_mailer or _is_local_base_url():
            return
        raise MailerError(
            "RALLY_MAILER_BACKEND=console is refused while OAuth is enabled on a non-local "
            "RALLY_BASE_URL. Use smtp, http or resend."
        )
    if backend not in {"smtp", "http", "resend"}:
        raise MailerError(f"Unsupported RALLY_MAILER_BACKEND: {backend!r}")
    if not _sender_domain(settings.rally_mail_from):
        raise MailerError("RALLY_MAIL_FROM must contain a valid sender address when OAuth sign-in is enabled.")
    if backend == "resend" and not settings.resend_api_key.strip():
        raise MailerError("RESEND_API_KEY is required when OAuth sign-in uses the resend mailer.")
    if backend == "http" and not (settings.mailer_url.strip() and settings.mailer_auth_token.strip()):
        raise MailerError("MAILER_URL and MAILER_AUTH_TOKEN are required when OAuth sign-in uses the http mailer.")
    if backend == "smtp":
        if not settings.rally_smtp_host.strip():
            raise MailerError("RALLY_SMTP_HOST is required when OAuth sign-in uses the smtp mailer.")
        if settings.rally_smtp_security.strip().lower() not in {"starttls", "ssl", "none"}:
            raise MailerError("RALLY_SMTP_SECURITY must be starttls, ssl or none.")


def get_mailer() -> Mailer:
    """Return the configured Mailer instance."""
    if _mailer_override is not None:
        return _mailer_override

    backend = settings.rally_mailer_backend.strip().lower()
    if backend == "console":
        if settings.rally_oauth_enabled and not (
            settings.rally_oauth_allow_console_mailer or _is_local_base_url()
        ):
            raise MailerError("ConsoleMailer is refused while OAuth is enabled in production.")
        return ConsoleMailer()
    if backend == "http":
        return HttpMailer(
            url=settings.mailer_url,
            token=settings.mailer_auth_token,
            from_address=settings.rally_mail_from,
            timeout=settings.rally_mailer_timeout,
        )
    if backend == "smtp":
        return SmtpMailer(
            host=settings.rally_smtp_host,
            port=settings.rally_smtp_port,
            username=settings.rally_smtp_username,
            password=settings.rally_smtp_password,
            from_address=settings.rally_mail_from,
            security=settings.rally_smtp_security,
            timeout=settings.rally_mailer_timeout,
        )
    if backend == "resend":
        return ResendMailer(
            api_key=settings.resend_api_key,
            from_address=settings.rally_mail_from,
            timeout=settings.rally_mailer_timeout,
        )
    raise MailerError(f"Unsupported RALLY_MAILER_BACKEND: {backend!r}")


async def send_otp_email(to_email: str, code: str, expires_minutes: int) -> None:
    """Send a Rally sign-in one-time code email."""
    mailer = get_mailer()
    subject = f"Your Rally sign-in code: {code}"
    text = (
        f"Your Rally verification code is: {code}\n\n"
        "Enter this code in your browser to finish connecting your AI client to Rally.\n"
        f"This code expires in {expires_minutes} minutes and can only be used once.\n\n"
        "If you did not request this code, you can safely ignore this email."
    )
    await mailer.send_email(to=to_email, subject=subject, text=text)
