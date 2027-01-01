"""OAuth 2.1 self-serve sign-in provider and email-OTP routes for Rally MCP."""

from __future__ import annotations

import hashlib
import hmac
import html
import ipaddress
import re
import secrets
import uuid
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlencode, urlparse

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    OAuthAuthorizationServerProvider,
    RefreshToken,
    RegistrationError,
    TokenError,
    construct_redirect_uri,
)
from mcp.server.auth.routes import (
    create_auth_routes,
    create_protected_resource_routes,
)
from mcp.server.auth.settings import ClientRegistrationOptions, RevocationOptions
from mcp.shared.auth import InvalidRedirectUriError, OAuthClientInformationFull, OAuthToken
from pydantic import AnyHttpUrl, AnyUrl
import asyncio
import logging

from sqlalchemy import delete, func, or_, select, text, update
from starlette.routing import Route

from rally_mcp.auth import hash_token
from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.mailer import MailerError, send_otp_email
from rally_mcp.models import (
    Agent,
    RallyRoom,
    RoomMessage,
    OAuthAuthorizationCode,
    OAuthAuthRequest,
    OAuthClient,
    OAuthClientAgent,
    OAuthOtpChallenge,
    OAuthTokenRecord,
    OAuthUser,
)

logger = logging.getLogger(__name__)

DEFAULT_SCOPES = ["rally"]
VALID_SCOPES = ["rally"]

_EMAIL_RE = re.compile(r"^[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)+$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_UNSAFE_REDIRECT_SCHEMES = {"javascript", "data", "vbscript", "file", "blob"}
_LOOPBACK_HOSTS = {"localhost", "127.0.0.1", "::1"}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_email(email: str) -> str:
    return email.strip().lower()


def _is_valid_email(email: str) -> bool:
    if not email or len(email) > 320:
        return False
    return bool(_EMAIL_RE.match(email))


def is_email_allowed(email: str, allowlist_raw: str | None = None) -> bool:
    """Return True if email is permitted by the optional comma-separated allowlist.

    Entries may be exact addresses (e.g. alice@example.com) or domain suffixes
    starting with @ (e.g. @example.com). An empty allowlist allows all emails.
    """
    raw = settings.rally_oauth_allowed_emails if allowlist_raw is None else allowlist_raw
    entries = [item.strip().lower() for item in raw.split(",") if item.strip()]
    if not entries:
        return True
    clean = _normalize_email(email)
    for entry in entries:
        if entry.startswith("@"):
            if clean.endswith(entry) and len(clean) > len(entry):
                return True
        elif clean == entry:
            return True
    return False


def _hash_otp(challenge_id: uuid.UUID, code: str) -> str:
    return hashlib.sha256(f"{challenge_id}:{code}".encode("utf-8")).hexdigest()


def _validate_redirect_uri(uri: str) -> None:
    parsed = urlparse(uri)
    scheme = (parsed.scheme or "").lower()
    if not scheme or scheme in _UNSAFE_REDIRECT_SCHEMES:
        raise RegistrationError("invalid_redirect_uri", f"Unsupported redirect_uri scheme: {scheme!r}")
    if parsed.fragment:
        raise RegistrationError("invalid_redirect_uri", "redirect_uri must not contain a fragment")
    if scheme in ("http", "https") and not (parsed.hostname or "").strip():
        raise RegistrationError("invalid_redirect_uri", "http/https redirect_uri must include a hostname")
    if scheme == "http":
        host = (parsed.hostname or "").lower()
        if host not in _LOOPBACK_HOSTS:
            raise RegistrationError(
                "invalid_redirect_uri",
                "Plain http redirect_uri is only permitted for loopback hosts (localhost, 127.0.0.1, [::1])",
            )


def _parse_ip(value: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        ip = ipaddress.ip_address(value.strip())
    except ValueError:
        return None
    return getattr(ip, "ipv4_mapped", None) or ip


def _is_trusted_proxy(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    entries = [e.strip() for e in settings.rally_trusted_proxies.split(",") if e.strip()]
    return any(ip in ipaddress.ip_network(entry, strict=False) for entry in entries)


def _client_ip(request: Request) -> str:
    """Client address for rate limiting.

    The configured header is read only when the socket peer is a trusted proxy. The header is
    walked from the right, skipping trusted proxies, because clients can forge the left side.
    """
    peer = _parse_ip(request.client.host) if request.client else None
    if peer is None:
        return "unknown"
    if not _is_trusted_proxy(peer):
        return str(peer)
    raw = ",".join(request.headers.getlist(settings.rally_client_ip_header))
    current = peer
    for part in reversed(raw.split(",")):
        ip = _parse_ip(part)
        if ip is None:
            break
        current = ip
        if not _is_trusted_proxy(ip):
            break
    return str(current)


_request_ip_var: ContextVar[str | None] = ContextVar("rally_request_ip", default=None)


class ClientIPMiddleware:
    """Expose the client address to the OAuth provider, which never sees the request."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        token = _request_ip_var.set(_client_ip(Request(scope)))
        try:
            await self.app(scope, receive, send)
        finally:
            _request_ip_var.reset(token)


async def _lock_family(session: Any, family_id: uuid.UUID) -> None:
    """Serialize rotation and revocation so a new token cannot slip past a family revocation."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:family, 0))"), {"family": str(family_id)}
    )


async def _revoke_family(family_id: uuid.UUID) -> None:
    async with get_session() as session:
        await _lock_family(session, family_id)
        await session.execute(
            update(OAuthTokenRecord)
            .where(OAuthTokenRecord.family_id == family_id, OAuthTokenRecord.revoked_at.is_(None))
            .values(revoked_at=_utcnow())
        )


def redirect_display_host(uri: str) -> str:
    """Human-readable destination of the authorization redirect, for the consent notice."""
    parsed = urlparse(uri)
    scheme = (parsed.scheme or "").lower()
    if scheme in ("http", "https"):
        host = parsed.hostname or ""
        if parsed.port:
            host = f"{host}:{parsed.port}"
        return host or uri
    if parsed.netloc:
        return f"{scheme}://{parsed.netloc}"
    return f"{scheme}:" if scheme else uri


def _slugify_client_name(client_name: str | None) -> str:
    base = _SLUG_RE.sub("_", (client_name or "client").strip().lower()).strip("_")
    if not base:
        base = "client"
    return base[:40]


def get_issuer_url() -> str:
    return (settings.rally_oauth_issuer_url or settings.rally_base_url).rstrip("/")


def get_resource_url() -> str:
    return f"{settings.rally_base_url.rstrip('/')}/mcp"


def get_protected_resource_metadata_url() -> str:
    return f"{settings.rally_base_url.rstrip('/')}/.well-known/oauth-protected-resource/mcp"


class RallyAuthorizationCode(AuthorizationCode):
    user_id: uuid.UUID
    agent_id: uuid.UUID


class RallyRefreshToken(RefreshToken):
    user_id: uuid.UUID
    agent_id: uuid.UUID


class RallyAccessToken(AccessToken):
    user_id: uuid.UUID
    agent_id: uuid.UUID


def _loopback_redirect_matches(requested_uri: str, registered_uri: str) -> bool:
    """RFC 8252 Section 7.3: allow any port for loopback HTTP redirect URIs."""
    req = urlparse(requested_uri)
    reg = urlparse(registered_uri)
    if (req.scheme or "").lower() != "http" or (reg.scheme or "").lower() != "http":
        return False
    if req.fragment or reg.fragment:
        return False
    req_host = (req.hostname or "").lower()
    reg_host = (reg.hostname or "").lower()
    if req_host not in _LOOPBACK_HOSTS or req_host != reg_host:
        return False
    return (req.path or "") == (reg.path or "") and (req.query or "") == (reg.query or "")


class RallyOAuthClientInfo(OAuthClientInformationFull):
    """OAuthClientInformationFull with RFC 8252 loopback dynamic port support."""

    def validate_redirect_uri(self, redirect_uri: AnyUrl | None) -> AnyUrl:
        if redirect_uri is not None:
            if self.redirect_uris:
                if redirect_uri in self.redirect_uris:
                    return redirect_uri
                req_str = str(redirect_uri)
                for reg_uri in self.redirect_uris:
                    if _loopback_redirect_matches(req_str, str(reg_uri)):
                        return redirect_uri
            raise InvalidRedirectUriError(f"Redirect URI '{redirect_uri}' not registered for client")
        if self.redirect_uris and len(self.redirect_uris) == 1:
            return self.redirect_uris[0]
        raise InvalidRedirectUriError(
            "redirect_uri must be specified unless the client has exactly one registered URI"
        )


class RallyOAuthProvider(
    OAuthAuthorizationServerProvider[RallyAuthorizationCode, RallyRefreshToken, RallyAccessToken]
):
    """PostgreSQL-backed OAuth 2.1 Authorization Server provider for Rally MCP."""

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        async with get_session() as session:
            row = await session.get(OAuthClient, client_id)
            if row is None:
                return None
            payload = dict(row.metadata_ or {})
            payload.update(
                {
                    "client_id": row.client_id,
                    "client_name": row.client_name,
                    "client_secret": row.client_secret,
                    "client_secret_expires_at": row.client_secret_expires_at,
                    "client_id_issued_at": row.client_id_issued_at,
                    "token_endpoint_auth_method": row.token_endpoint_auth_method,
                    "redirect_uris": row.redirect_uris,
                    "grant_types": row.grant_types,
                    "response_types": row.response_types,
                    "scope": row.scope,
                }
            )
            return RallyOAuthClientInfo.model_validate(payload)

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        if not client_info.redirect_uris:
            raise RegistrationError("invalid_redirect_uri", "At least one redirect_uri is required")
        redirect_uris = [str(uri) for uri in client_info.redirect_uris]
        for uri in redirect_uris:
            _validate_redirect_uri(uri)

        dumped = client_info.model_dump(mode="json")
        client_name = (client_info.client_name or "MCP Client").strip()[:200] or "MCP Client"
        async with get_session() as session:
            await session.execute(text("SELECT pg_advisory_xact_lock(72616702)"))
            total_clients = (await session.execute(select(func.count(OAuthClient.client_id)))).scalar_one()
            clients_full = total_clients >= settings.rally_oauth_max_clients
            request_ip = _request_ip_var.get()
            ip_limit = settings.rally_oauth_register_ip_hourly_limit
            ip_limited = False
            if request_ip and ip_limit > 0:
                recent = (
                    await session.execute(
                        select(func.count(OAuthClient.client_id)).where(
                            OAuthClient.registration_ip == request_ip,
                            OAuthClient.created_at > _utcnow() - timedelta(hours=1),
                        )
                    )
                ).scalar_one()
                ip_limited = recent >= ip_limit
            if not clients_full and not ip_limited:
                session.add(
                    OAuthClient(
                        client_id=client_info.client_id,
                        client_name=client_name,
                        client_secret=client_info.client_secret,
                        client_secret_expires_at=client_info.client_secret_expires_at,
                        client_id_issued_at=client_info.client_id_issued_at,
                        token_endpoint_auth_method=client_info.token_endpoint_auth_method or "none",
                        redirect_uris=redirect_uris,
                        grant_types=list(client_info.grant_types or ["authorization_code"]),
                        response_types=list(client_info.response_types or ["code"]),
                        scope=client_info.scope,
                        metadata_=dumped,
                        registration_ip=request_ip,
                    )
                )
        # Raise outside the session: get_session rolls back on exceptions, and the SDK's
        # RegistrationError is a frozen dataclass that cannot carry a traceback assignment.
        if clients_full or ip_limited:
            raise RegistrationError(
                "invalid_client_metadata",
                "Client registration limit reached. Please try again later.",
            )

    async def authorize(
        self,
        client: OAuthClientInformationFull,
        params: AuthorizationParams,
    ) -> str:
        tx_id = secrets.token_urlsafe(32)
        csrf_token = secrets.token_urlsafe(32)
        now = _utcnow()
        expires_at = now + timedelta(seconds=settings.rally_oauth_login_tx_ttl_seconds)
        scopes = list(params.scopes) if params.scopes else list(DEFAULT_SCOPES)

        async with get_session() as session:
            session.add(
                OAuthAuthRequest(
                    tx_id=tx_id,
                    client_id=client.client_id,
                    redirect_uri=str(params.redirect_uri),
                    redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,
                    code_challenge=params.code_challenge,
                    state=params.state,
                    scopes=scopes,
                    resource=params.resource,
                    csrf_token=csrf_token,
                    expires_at=expires_at,
                )
            )

        return f"{get_issuer_url()}/oauth/login?{urlencode({'tx': tx_id})}"

    async def load_authorization_code(
        self,
        client: OAuthClientInformationFull,
        authorization_code: str,
    ) -> RallyAuthorizationCode | None:
        code_hash = hash_token(authorization_code)
        now = _utcnow()
        async with get_session() as session:
            row = await session.get(OAuthAuthorizationCode, code_hash)
            if row is None:
                return None
            if row.client_id != client.client_id or row.consumed_at is not None or row.expires_at <= now:
                return None
            return RallyAuthorizationCode(
                code=authorization_code,
                scopes=list(row.scopes or DEFAULT_SCOPES),
                expires_at=row.expires_at.timestamp(),
                client_id=row.client_id,
                code_challenge=row.code_challenge,
                redirect_uri=AnyUrl(row.redirect_uri),
                redirect_uri_provided_explicitly=row.redirect_uri_provided_explicitly,
                resource=row.resource,
                subject=str(row.user_id),
                user_id=row.user_id,
                agent_id=row.agent_id,
            )

    async def exchange_authorization_code(
        self,
        client: OAuthClientInformationFull,
        authorization_code: RallyAuthorizationCode,
    ) -> OAuthToken:
        code_hash = hash_token(authorization_code.code)
        now = _utcnow()
        access_token = f"rally_at_{secrets.token_urlsafe(32)}"
        refresh_token = f"rally_rt_{secrets.token_urlsafe(32)}"
        access_expires = now + timedelta(seconds=settings.rally_oauth_access_token_ttl_seconds)
        refresh_expires = now + timedelta(seconds=settings.rally_oauth_refresh_token_ttl_seconds)

        async with get_session() as session:
            stmt = (
                select(OAuthAuthorizationCode)
                .where(OAuthAuthorizationCode.code_hash == code_hash)
                .with_for_update()
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            if (
                row is None
                or row.client_id != client.client_id
                or row.consumed_at is not None
                or row.expires_at <= now
            ):
                raise TokenError("invalid_grant", "Authorization code is invalid or already used")
            claimed = await session.execute(
                update(OAuthAuthorizationCode)
                .where(
                    OAuthAuthorizationCode.code_hash == code_hash,
                    OAuthAuthorizationCode.consumed_at.is_(None),
                )
                .values(consumed_at=now)
            )
            if claimed.rowcount != 1:
                raise TokenError("invalid_grant", "Authorization code is invalid or already used")

            scopes = list(row.scopes or DEFAULT_SCOPES)
            family_id = uuid.uuid4()
            session.add(
                OAuthTokenRecord(
                    token_hash=hash_token(access_token),
                    token_type="access",
                    client_id=client.client_id,
                    user_id=row.user_id,
                    agent_id=row.agent_id,
                    scopes=scopes,
                    resource=row.resource,
                    expires_at=access_expires,
                    family_id=family_id,
                )
            )
            session.add(
                OAuthTokenRecord(
                    token_hash=hash_token(refresh_token),
                    token_type="refresh",
                    client_id=client.client_id,
                    user_id=row.user_id,
                    agent_id=row.agent_id,
                    scopes=scopes,
                    resource=row.resource,
                    expires_at=refresh_expires,
                    family_id=family_id,
                )
            )

        return OAuthToken(
            access_token=access_token,
            token_type="Bearer",
            expires_in=settings.rally_oauth_access_token_ttl_seconds,
            scope=" ".join(scopes),
            refresh_token=refresh_token,
        )

    async def load_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: str,
    ) -> RallyRefreshToken | None:
        token_hash = hash_token(refresh_token)
        now = _utcnow()
        async with get_session() as session:
            row = await session.get(OAuthTokenRecord, token_hash)
            if row is None or row.token_type != "refresh" or row.client_id != client.client_id:
                return None
            reused_family = row.family_id if row.revoked_at is not None else None
            if row.revoked_at is None and row.expires_at > now:
                return RallyRefreshToken(
                    token=refresh_token,
                    client_id=row.client_id,
                    scopes=list(row.scopes or DEFAULT_SCOPES),
                    expires_at=int(row.expires_at.timestamp()),
                    resource=row.resource,
                    subject=str(row.user_id),
                    user_id=row.user_id,
                    agent_id=row.agent_id,
                )
        if reused_family is not None:
            # A rotated token came back, so it may be stolen: end every token from that sign-in.
            logger.warning("Refresh token reuse detected; revoking token family")
            await _revoke_family(reused_family)
        return None

    async def exchange_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: RallyRefreshToken,
        scopes: list[str],
    ) -> OAuthToken:
        old_hash = hash_token(refresh_token.token)
        now = _utcnow()
        new_access = f"rally_at_{secrets.token_urlsafe(32)}"
        new_refresh = f"rally_rt_{secrets.token_urlsafe(32)}"
        access_expires = now + timedelta(seconds=settings.rally_oauth_access_token_ttl_seconds)
        refresh_expires = now + timedelta(seconds=settings.rally_oauth_refresh_token_ttl_seconds)
        granted_scopes = list(scopes) if scopes else list(refresh_token.scopes or DEFAULT_SCOPES)

        async with get_session() as session:
            row = await session.get(OAuthTokenRecord, old_hash)
            # Tokens from before families existed get one on their first rotation.
            family_id = (row.family_id if row is not None else None) or uuid.uuid4()
            await _lock_family(session, family_id)
            row = (
                await session.execute(
                    select(OAuthTokenRecord)
                    .where(OAuthTokenRecord.token_hash == old_hash)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if (
                row is None
                or row.token_type != "refresh"
                or row.client_id != client.client_id
                or row.revoked_at is not None
                or row.expires_at <= now
            ):
                raise TokenError("invalid_grant", "Refresh token is invalid or revoked")
            # Rotate refresh token on every exchange.
            row.revoked_at = now
            row.family_id = family_id

            session.add(
                OAuthTokenRecord(
                    token_hash=hash_token(new_access),
                    token_type="access",
                    client_id=client.client_id,
                    user_id=row.user_id,
                    agent_id=row.agent_id,
                    scopes=granted_scopes,
                    resource=row.resource,
                    expires_at=access_expires,
                    family_id=family_id,
                )
            )
            session.add(
                OAuthTokenRecord(
                    token_hash=hash_token(new_refresh),
                    token_type="refresh",
                    client_id=client.client_id,
                    user_id=row.user_id,
                    agent_id=row.agent_id,
                    scopes=granted_scopes,
                    resource=row.resource,
                    expires_at=refresh_expires,
                    family_id=family_id,
                )
            )

        return OAuthToken(
            access_token=new_access,
            token_type="Bearer",
            expires_in=settings.rally_oauth_access_token_ttl_seconds,
            scope=" ".join(granted_scopes),
            refresh_token=new_refresh,
        )

    async def load_access_token(self, token: str) -> RallyAccessToken | None:
        token_hash = hash_token(token)
        now = _utcnow()
        async with get_session() as session:
            row = await session.get(OAuthTokenRecord, token_hash)
            if (
                row is None
                or row.token_type != "access"
                or row.revoked_at is not None
                or row.expires_at <= now
            ):
                return None
            return RallyAccessToken(
                token=token,
                client_id=row.client_id,
                scopes=list(row.scopes or DEFAULT_SCOPES),
                expires_at=int(row.expires_at.timestamp()),
                resource=row.resource,
                subject=str(row.user_id),
                user_id=row.user_id,
                agent_id=row.agent_id,
            )

    async def revoke_token(self, token: RallyAccessToken | RallyRefreshToken) -> None:
        """Revoke a token and everything else issued from the same sign-in."""
        async with get_session() as session:
            row = await session.get(OAuthTokenRecord, hash_token(token.token))
            family_id = row.family_id if row is not None else None
            if row is not None and family_id is None and row.revoked_at is None:
                row.revoked_at = _utcnow()
        if family_id is not None:
            await _revoke_family(family_id)


class SignupLimitError(RuntimeError):
    """Raised when a beta cap prevents creating a new user or client agent."""


async def _provision_user_and_agent(email: str, client_id: str) -> tuple[OAuthUser, Agent]:
    """Ensure the verified email has its own isolated non-default tenant and
    an agent for this OAuth client inside that tenant."""
    now = _utcnow()
    async with get_session() as session:
        user = (
            await session.execute(select(OAuthUser).where(OAuthUser.email == email).with_for_update())
        ).scalar_one_or_none()
        if user is None:
            await session.execute(text("SELECT pg_advisory_xact_lock(72616703)"))
            user = (
                await session.execute(select(OAuthUser).where(OAuthUser.email == email).with_for_update())
            ).scalar_one_or_none()
            if user is None:
                total_users = (await session.execute(select(func.count(OAuthUser.id)))).scalar_one()
                if settings.rally_oauth_max_signups > 0 and total_users >= settings.rally_oauth_max_signups:
                    raise SignupLimitError("Rally beta sign-ups are currently full.")
                # Dedicated tenant per verified email; guaranteed never to be "default".
                tenant_id = f"usr_{uuid.uuid4().hex[:16]}"
                user = OAuthUser(email=email, tenant_id=tenant_id, last_login_at=now)
                session.add(user)
                await session.flush()
            else:
                user.last_login_at = now
        else:
            user.last_login_at = now

        client = await session.get(OAuthClient, client_id)
        client_name = (client.client_name if client else "MCP Client") or "MCP Client"

        mapping = (
            await session.execute(
                select(OAuthClientAgent).where(
                    OAuthClientAgent.user_id == user.id,
                    OAuthClientAgent.client_id == client_id,
                )
            )
        ).scalar_one_or_none()
        if mapping is not None:
            existing_agent = await session.get(Agent, mapping.agent_id)
            if existing_agent is not None:
                return user, existing_agent

        agent_count = (
            await session.execute(
                select(func.count(Agent.id)).where(Agent.tenant_id == user.tenant_id)
            )
        ).scalar_one()
        if agent_count >= settings.rally_oauth_max_agents_per_tenant:
            raise SignupLimitError(
                "This workspace has reached its limit of connected clients."
            )

        base_slug = _slugify_client_name(client_name)
        candidate = base_slug
        taken = set(
            (
                await session.execute(
                    select(Agent.name).where(Agent.tenant_id == user.tenant_id)
                )
            )
            .scalars()
            .all()
        )
        if candidate in taken:
            short_id = _SLUG_RE.sub("", client_id.lower())[:6] or secrets.token_hex(3)
            candidate = f"{base_slug}_{short_id}"
            while candidate in taken:
                candidate = f"{base_slug}_{secrets.token_hex(3)}"

        # Unusable sentinel hash satisfies NOT NULL UNIQUE on agents.token_hash without
        # altering the existing agents table; OAuth access tokens authenticate via oauth_tokens.
        sentinel_hash = hash_token(f"oauth_only_{secrets.token_urlsafe(32)}")
        agent = Agent(
            tenant_id=user.tenant_id,
            name=candidate,
            display_name=client_name,
            platform=base_slug[:100],
            description=f"Connected via Rally OAuth ({client_name})",
            capabilities=["mcp"],
            token_hash=sentinel_hash,
        )
        session.add(agent)
        await session.flush()

        session.add(
            OAuthClientAgent(
                user_id=user.id,
                client_id=client_id,
                agent_id=agent.id,
            )
        )
        await session.flush()
        return user, agent


def _legal_links() -> str:
    links = [
        ("Privacy", settings.rally_privacy_url),
        ("Terms", settings.rally_terms_url),
        ("Support", settings.rally_support_url),
    ]
    items = [f'<a href="{html.escape(url.strip())}">{label}</a>' for label, url in links if url.strip()]
    return f'<p class="legal">{" &middot; ".join(items)}</p>' if items else ""


# Double-submit CSRF cookie for the sign-in forms. SameSite=Lax keeps it off cross-site POSTs.
# Over HTTPS the __Host- prefix is used: it requires Secure, Path=/ and no Domain, so other
# hosts cannot set it. Plain-HTTP local runs (for example the Docker smoke test) use a
# non-Secure cookie, because browsers drop Secure cookies sent over HTTP.
CSRF_COOKIE_NAME = "__Host-rally_csrf"
CSRF_COOKIE_NAME_HTTP = "rally_csrf"


def _request_is_https(request: Request) -> bool:
    # Behind the Cloudflare tunnel Traefik sets X-Forwarded-Proto: http on every
    # request, including HTTPS visitors, so only Cloudflare's CF-Visitor header
    # tells the original scheme. Fall back to X-Forwarded-Proto / the request
    # scheme for direct access (for example the plain-HTTP Docker smoke test).
    visitor = request.headers.get("cf-visitor", "").replace(" ", "").lower()
    if '"scheme":"https"' in visitor:
        return True
    if '"scheme":"http"' in visitor:
        return False
    forwarded = request.headers.get("x-forwarded-proto", "").split(",")[0].strip().lower()
    if forwarded:
        return forwarded == "https"
    return request.url.scheme == "https"


def _csrf_cookie_name(request: Request) -> str:
    return CSRF_COOKIE_NAME if _request_is_https(request) else CSRF_COOKIE_NAME_HTTP


def _csrf_cookie_ok(request: Request, csrf: str) -> bool:
    cookie = request.cookies.get(_csrf_cookie_name(request), "")
    return bool(cookie) and bool(csrf) and hmac.compare_digest(cookie.encode(), csrf.encode())


def _set_csrf_cookie(resp: HTMLResponse, csrf_token: str, request: Request) -> HTMLResponse:
    https = _request_is_https(request)
    resp.set_cookie(
        CSRF_COOKIE_NAME if https else CSRF_COOKIE_NAME_HTTP,
        csrf_token,
        max_age=max(60, int(settings.rally_oauth_login_tx_ttl_seconds)),
        path="/",
        secure=https,
        httponly=True,
        samesite="lax",
    )
    return resp


def _render_page(*, title: str, heading: str, body_html: str, error: str | None = None) -> HTMLResponse:
    error_block = (
        f'<div class="err" role="alert">{html.escape(error)}</div>' if error else ""
    )
    page = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(title)} — Rally</title>
<style>
  :root {{ color-scheme: dark; }}
  body {{
    margin: 0; min-height: 100vh; display: grid; place-items: center;
    background: #0b0d12; color: #e8ecf3;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  }}
  main {{
    width: 100%; max-width: 400px; margin: 16px; padding: 28px;
    background: #141821; border: 1px solid #232a38; border-radius: 14px;
    box-shadow: 0 12px 32px rgba(0, 0, 0, 0.45);
  }}
  .brand {{ font-size: 13px; letter-spacing: 0.08em; text-transform: uppercase; color: #7c93ff; font-weight: 600; }}
  h1 {{ margin: 6px 0 8px; font-size: 22px; font-weight: 600; }}
  p {{ margin: 0 0 18px; color: #a7b1c2; font-size: 14px; line-height: 1.5; }}
  label {{ display: block; font-size: 13px; color: #c7d0df; margin-bottom: 6px; }}
  input[type="email"], input[type="text"] {{
    width: 100%; box-sizing: border-box; padding: 11px 12px;
    background: #0e1118; color: #f3f6fb; border: 1px solid #2a3345; border-radius: 8px;
    font-size: 15px; margin-bottom: 14px;
  }}
  input.otp {{ letter-spacing: 0.25em; font-size: 20px; text-align: center; font-variant-numeric: tabular-nums; }}
  button {{
    width: 100%; padding: 11px 14px; border: 0; border-radius: 8px;
    background: #5b72ff; color: #fff; font-size: 15px; font-weight: 600; cursor: pointer;
  }}
  button:hover {{ background: #6d82ff; }}
  .err {{
    margin-bottom: 14px; padding: 10px 12px; border-radius: 8px;
    background: #3a1720; border: 1px solid #7a293c; color: #ffd4dc; font-size: 13px;
  }}
  .consent {{ margin: 0 0 16px; padding: 10px 12px; border-radius: 8px; background: #0e1118; border: 1px solid #2a3345; font-size: 13px; line-height: 1.6; word-break: break-all; }}
  .consent span {{ color: #a7b1c2; }}
  .consent .warn {{ margin-top: 6px; color: #e0b15a; word-break: normal; }}
  .note {{ margin-top: 14px; font-size: 12px; color: #7d8799; }}
  .legal {{ margin: 18px 0 0; text-align: center; font-size: 12px; color: #7d8799; }}
  .legal a {{ color: #a7b1c2; }}
</style>
</head>
<body>
  <!--email_off-->
  <main>
    <div class="brand">Rally</div>
    <h1>{html.escape(heading)}</h1>
    {error_block}
    {body_html}
    {_legal_links()}
  </main>
  <!--/email_off-->
</body>
</html>"""
    return HTMLResponse(
        content=page,
        headers={
            "Cache-Control": "no-store",
            "Pragma": "no-cache",
            "X-Frame-Options": "DENY",
            "X-Content-Type-Options": "nosniff",
            "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https: http://localhost:* http://127.0.0.1:* http://[::1]:*; frame-ancestors 'none'",
        },
    )


def _consent_block(client_name: str, redirect_host: str) -> str:
    return (
        '<div class="consent"><div><span>App requesting access:</span> '
        f"<strong>{html.escape(client_name)}</strong></div>"
        "<div><span>After sign-in you will be returned to:</span> "
        f"<strong>{html.escape(redirect_host)}</strong></div>"
        "<div class=\"warn\">Only continue if you started this connection yourself and recognise that destination.</div></div>"
    )


def _render_email_form(
    *,
    tx_id: str,
    csrf_token: str,
    client_name: str,
    redirect_host: str = "",
    email: str = "",
    error: str | None = None,
) -> HTMLResponse:
    body = f"""
    {_consent_block(client_name, redirect_host)}
    <p>Sign in with your email to connect <strong>{html.escape(client_name)}</strong> to your private Rally workspace.</p>
    <form method="post" action="/oauth/login/start">
      <input type="hidden" name="tx" value="{html.escape(tx_id)}">
      <input type="hidden" name="csrf" value="{html.escape(csrf_token)}">
      <label for="email">Email address</label>
      <input id="email" name="email" type="email" required autocomplete="email" placeholder="you@example.com" value="{html.escape(email)}">
      <button type="submit">Send sign-in code</button>
    </form>
    <p class="note">We'll email you a 6-digit one-time code. Each email gets its own isolated Rally workspace.</p>
    """
    return _render_page(title="Sign in", heading="Sign in to Rally", body_html=body, error=error)


def _render_otp_form(
    *,
    tx_id: str,
    challenge_id: str,
    csrf_token: str,
    client_name: str,
    redirect_host: str = "",
    email: str,
    error: str | None = None,
) -> HTMLResponse:
    body = f"""
    {_consent_block(client_name, redirect_host)}
    <p>Enter the 6-digit code sent to <strong>{html.escape(email)}</strong> to connect <strong>{html.escape(client_name)}</strong>.</p>
    <form method="post" action="/oauth/login/verify">
      <input type="hidden" name="tx" value="{html.escape(tx_id)}">
      <input type="hidden" name="challenge_id" value="{html.escape(challenge_id)}">
      <input type="hidden" name="csrf" value="{html.escape(csrf_token)}">
      <label for="code">Verification code</label>
      <input id="code" class="otp" name="code" type="text" inputmode="numeric" pattern="[0-9]{{6}}" maxlength="6" required autocomplete="one-time-code" placeholder="000000">
      <button type="submit">Verify and connect</button>
    </form>
    <p class="note">Code expires in {max(1, settings.rally_oauth_otp_ttl_seconds // 60)} minutes.</p>
    """
    return _render_page(title="Enter code", heading="Check your email", body_html=body, error=error)


async def _load_active_auth_request(tx_id: str) -> tuple[OAuthAuthRequest | None, str, str]:
    now = _utcnow()
    async with get_session() as session:
        req = await session.get(OAuthAuthRequest, tx_id)
        if req is None or req.consumed_at is not None or req.expires_at <= now:
            return None, "MCP Client", ""
        client = await session.get(OAuthClient, req.client_id)
        client_name = (client.client_name if client else "MCP Client") or "MCP Client"
        return req, client_name, redirect_display_host(req.redirect_uri)


async def cleanup_expired_oauth_rows() -> dict[str, int]:
    """Delete expired OAuth rows and abandoned client registrations.

    OTP challenges are kept for at least two hours so the hourly email caps stay accurate.
    """
    now = _utcnow()
    removed: dict[str, int] = {}
    async with get_session() as session:
        res = await session.execute(
            delete(OAuthOtpChallenge).where(
                OAuthOtpChallenge.created_at < now - timedelta(hours=2),
                OAuthOtpChallenge.expires_at < now,
            )
        )
        removed["otp_challenges"] = res.rowcount or 0
        res = await session.execute(
            delete(OAuthAuthRequest).where(OAuthAuthRequest.expires_at < now - timedelta(hours=1))
        )
        removed["auth_requests"] = res.rowcount or 0
        res = await session.execute(
            delete(OAuthAuthorizationCode).where(OAuthAuthorizationCode.expires_at < now - timedelta(hours=1))
        )
        removed["authorization_codes"] = res.rowcount or 0
        res = await session.execute(
            delete(OAuthTokenRecord).where(OAuthTokenRecord.expires_at < now - timedelta(days=1))
        )
        removed["tokens"] = res.rowcount or 0
        used_clients = select(OAuthClientAgent.client_id)
        token_clients = select(OAuthTokenRecord.client_id)
        pending_clients = select(OAuthAuthRequest.client_id)
        cutoff = now - timedelta(seconds=settings.rally_oauth_unused_client_ttl_seconds)
        res = await session.execute(
            delete(OAuthClient).where(
                OAuthClient.created_at < cutoff,
                OAuthClient.client_id.not_in(used_clients),
                OAuthClient.client_id.not_in(token_clients),
                OAuthClient.client_id.not_in(pending_clients),
            )
        )
        removed["unused_clients"] = res.rowcount or 0
    return removed


async def oauth_cleanup_loop(interval_seconds: float = 900.0) -> None:
    """Periodically clean expired OAuth rows while the app is running."""
    while True:
        await asyncio.sleep(interval_seconds)
        try:
            await cleanup_expired_oauth_rows()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("OAuth cleanup failed")


def mount_oauth_routes(application: FastAPI, provider: RallyOAuthProvider | None = None) -> RallyOAuthProvider:
    """Attach MCP OAuth 2.1 metadata, DCR, authorize/token/revoke, and email-OTP routes."""
    oauth_provider = provider or RallyOAuthProvider()
    application.add_middleware(ClientIPMiddleware)
    issuer = AnyHttpUrl(get_issuer_url())
    resource = AnyHttpUrl(get_resource_url())

    prm_routes = create_protected_resource_routes(
        resource_url=resource,
        authorization_servers=[issuer],
        scopes_supported=VALID_SCOPES,
        resource_name="Rally MCP",
        resource_documentation=issuer,
    )
    # Also serve /.well-known/oauth-protected-resource at the root well-known path
    # for clients that probe the root path before the resource-suffixed path.
    if prm_routes:
        root_prm = Route(
            "/.well-known/oauth-protected-resource",
            endpoint=prm_routes[0].endpoint,
            methods=["GET", "OPTIONS"],
        )
        prm_routes = [root_prm, *prm_routes]

    auth_routes = create_auth_routes(
        provider=oauth_provider,
        issuer_url=issuer,
        service_documentation_url=issuer,
        client_registration_options=ClientRegistrationOptions(
            enabled=True,
            valid_scopes=VALID_SCOPES,
            default_scopes=DEFAULT_SCOPES,
        ),
        revocation_options=RevocationOptions(enabled=True),
    )

    for route in [*prm_routes, *auth_routes]:
        application.router.routes.append(route)

    @application.get("/oauth/login", response_class=HTMLResponse)
    async def oauth_login_page(request: Request, tx: str = "") -> HTMLResponse:
        if not tx:
            resp = _render_page(
                title="Invalid request",
                heading="Sign-in session missing",
                body_html="<p>Please start sign-in again from your AI client.</p>",
            )
            resp.status_code = 400
            return resp

        auth_req, client_name, redirect_host = await _load_active_auth_request(tx)
        if auth_req is None:
            resp = _render_page(
                title="Session expired",
                heading="Sign-in session expired",
                body_html="<p>This sign-in link has expired or was already used. Please restart sign-in from your AI client.</p>",
            )
            resp.status_code = 400
            return resp

        return _set_csrf_cookie(
            _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
                redirect_host=redirect_host,
            ),
            auth_req.csrf_token,
            request,
        )

    @application.post("/oauth/login/start", response_class=HTMLResponse)
    async def oauth_login_start(
        request: Request,
        tx: str = Form(...),
        csrf: str = Form(...),
        email: str = Form(...),
    ) -> HTMLResponse:
        auth_req, client_name, redirect_host = await _load_active_auth_request(tx)
        if auth_req is None:
            resp = _render_page(
                title="Session expired",
                heading="Sign-in session expired",
                body_html="<p>This sign-in link has expired or was already used. Please restart sign-in from your AI client.</p>",
            )
            resp.status_code = 400
            return resp

        if not hmac.compare_digest(auth_req.csrf_token.encode(), csrf.encode()) or not _csrf_cookie_ok(
            request, csrf
        ):
            resp = _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
            redirect_host=redirect_host,
                email=email,
                error="Invalid form token. Please try again.",
            )
            resp.status_code = 403
            return resp

        clean_email = _normalize_email(email)
        if not _is_valid_email(clean_email):
            resp = _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
            redirect_host=redirect_host,
                email=email,
                error="Please enter a valid email address.",
            )
            resp.status_code = 400
            return resp

        if not is_email_allowed(clean_email):
            resp = _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
            redirect_host=redirect_host,
                email=clean_email,
                error="This email address is not on the allowlist for this Rally instance.",
            )
            resp.status_code = 403
            return resp

        now = _utcnow()
        window_start = now - timedelta(seconds=settings.rally_oauth_otp_rate_window_seconds)
        ip = _client_ip(request)

        async with get_session() as session:
            email_count = (
                await session.execute(
                    select(func.count(OAuthOtpChallenge.id)).where(
                        OAuthOtpChallenge.email == clean_email,
                        OAuthOtpChallenge.created_at >= window_start,
                    )
                )
            ).scalar_one()
            if email_count >= settings.rally_oauth_otp_email_rate_limit:
                resp = _render_email_form(
                    tx_id=auth_req.tx_id,
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
            redirect_host=redirect_host,
                    email=clean_email,
                    error="Too many sign-in codes requested for this email. Please wait a few minutes and try again.",
                )
                resp.status_code = 429
                return resp

            ip_count = (
                await session.execute(
                    select(func.count(OAuthOtpChallenge.id)).where(
                        OAuthOtpChallenge.request_ip == ip,
                        OAuthOtpChallenge.created_at >= window_start,
                    )
                )
            ).scalar_one()
            if ip_count >= settings.rally_oauth_otp_ip_rate_limit:
                resp = _render_email_form(
                    tx_id=auth_req.tx_id,
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
            redirect_host=redirect_host,
                    email=clean_email,
                    error="Too many sign-in requests from this network. Please wait a few minutes and try again.",
                )
                resp.status_code = 429
                return resp

            await session.execute(text("SELECT pg_advisory_xact_lock(72616704)"))
            hour_ago = now - timedelta(hours=1)
            global_count = (
                await session.execute(
                    select(func.count(OAuthOtpChallenge.id)).where(OAuthOtpChallenge.created_at >= hour_ago)
                )
            ).scalar_one()
            if (
                settings.rally_oauth_global_email_hourly_limit > 0
                and global_count >= settings.rally_oauth_global_email_hourly_limit
            ):
                logger.warning("OAuth sign-in email global hourly cap reached")
                resp = _render_email_form(
                    tx_id=auth_req.tx_id,
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
                    redirect_host=redirect_host,
                    email=clean_email,
                    error="Rally sign-in emails are temporarily at capacity. Please try again later.",
                )
                resp.status_code = 429
                return resp

            otp_code = f"{secrets.randbelow(1_000_000):06d}"
            challenge_id = uuid.uuid4()
            expires_at = now + timedelta(seconds=settings.rally_oauth_otp_ttl_seconds)
            challenge = OAuthOtpChallenge(
                id=challenge_id,
                tx_id=auth_req.tx_id,
                email=clean_email,
                code_hash=_hash_otp(challenge_id, otp_code),
                request_ip=ip,
                attempts=0,
                max_attempts=settings.rally_oauth_otp_max_attempts,
                expires_at=expires_at,
            )
            session.add(challenge)

        try:
            expires_minutes = max(1, settings.rally_oauth_otp_ttl_seconds // 60)
            await send_otp_email(clean_email, otp_code, expires_minutes=expires_minutes)
        except MailerError:
            resp = _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
            redirect_host=redirect_host,
                email=clean_email,
                error="Could not deliver the sign-in email right now. Please try again shortly.",
            )
            resp.status_code = 502
            return resp

        return _render_otp_form(
            tx_id=auth_req.tx_id,
            challenge_id=str(challenge_id),
            csrf_token=auth_req.csrf_token,
            client_name=client_name,
            redirect_host=redirect_host,
            email=clean_email,
        )

    @application.post("/oauth/login/verify", response_model=None)
    async def oauth_login_verify(
        request: Request,
        tx: str = Form(...),
        challenge_id: str = Form(...),
        csrf: str = Form(...),
        code: str = Form(...),
    ) -> HTMLResponse | RedirectResponse:
        auth_req, client_name, redirect_host = await _load_active_auth_request(tx)
        if auth_req is None:
            resp = _render_page(
                title="Session expired",
                heading="Sign-in session expired",
                body_html="<p>This sign-in link has expired or was already used. Please restart sign-in from your AI client.</p>",
            )
            resp.status_code = 400
            return resp

        if not hmac.compare_digest(auth_req.csrf_token.encode(), csrf.encode()) or not _csrf_cookie_ok(
            request, csrf
        ):
            resp = _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
            redirect_host=redirect_host,
                error="Invalid form token. Please start again.",
            )
            resp.status_code = 403
            return resp

        try:
            parsed_challenge_id = uuid.UUID(challenge_id)
        except ValueError:
            resp = _render_email_form(
                tx_id=auth_req.tx_id,
                csrf_token=auth_req.csrf_token,
                client_name=client_name,
            redirect_host=redirect_host,
                error="Invalid verification challenge. Please request a new code.",
            )
            resp.status_code = 400
            return resp

        clean_code = code.strip()
        now = _utcnow()
        verified_email: str | None = None
        client_id = auth_req.client_id

        async with get_session() as session:
            challenge = (
                await session.execute(
                    select(OAuthOtpChallenge)
                    .where(
                        OAuthOtpChallenge.id == parsed_challenge_id,
                        OAuthOtpChallenge.tx_id == auth_req.tx_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()

            if challenge is None or challenge.consumed_at is not None or challenge.expires_at <= now:
                resp = _render_email_form(
                    tx_id=auth_req.tx_id,
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
            redirect_host=redirect_host,
                    error="That code has expired or was already used. Please request a new code.",
                )
                resp.status_code = 400
                return resp

            if challenge.attempts >= challenge.max_attempts:
                resp = _render_email_form(
                    tx_id=auth_req.tx_id,
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
            redirect_host=redirect_host,
                    email=challenge.email,
                    error="Too many incorrect attempts. Please request a new sign-in code.",
                )
                resp.status_code = 429
                return resp

            expected_hash = _hash_otp(challenge.id, clean_code)
            if not hmac.compare_digest(challenge.code_hash.encode(), expected_hash.encode()):
                challenge.attempts += 1
                remaining = max(0, challenge.max_attempts - challenge.attempts)
                if remaining == 0:
                    resp = _render_email_form(
                        tx_id=auth_req.tx_id,
                        csrf_token=auth_req.csrf_token,
                        client_name=client_name,
            redirect_host=redirect_host,
                        email=challenge.email,
                        error="Too many incorrect attempts. Please request a new sign-in code.",
                    )
                    resp.status_code = 429
                    return resp
                resp = _render_otp_form(
                    tx_id=auth_req.tx_id,
                    challenge_id=str(challenge.id),
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
            redirect_host=redirect_host,
                    email=challenge.email,
                    error=f"Incorrect code. {remaining} attempt{'s' if remaining != 1 else ''} remaining.",
                )
                resp.status_code = 400
                return resp

            # Re-verify allowlist at completion time as defense in depth.
            if not is_email_allowed(challenge.email):
                resp = _render_email_form(
                    tx_id=auth_req.tx_id,
                    csrf_token=auth_req.csrf_token,
                    client_name=client_name,
            redirect_host=redirect_host,
                    email=challenge.email,
                    error="This email address is not on the allowlist for this Rally instance.",
                )
                resp.status_code = 403
                return resp

            req_row = (
                await session.execute(
                    select(OAuthAuthRequest)
                    .where(OAuthAuthRequest.tx_id == auth_req.tx_id)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if req_row is None or req_row.consumed_at is not None or req_row.expires_at <= now:
                resp = _render_page(
                    title="Session expired",
                    heading="Sign-in session expired",
                    body_html="<p>This sign-in link has expired or was already used. Please restart sign-in from your AI client.</p>",
                )
                resp.status_code = 400
                return resp

            claimed = await session.execute(
                update(OAuthOtpChallenge)
                .where(
                    OAuthOtpChallenge.id == challenge.id,
                    OAuthOtpChallenge.consumed_at.is_(None),
                )
                .values(consumed_at=now)
            )
            claimed_req = await session.execute(
                update(OAuthAuthRequest)
                .where(
                    OAuthAuthRequest.tx_id == req_row.tx_id,
                    OAuthAuthRequest.consumed_at.is_(None),
                )
                .values(consumed_at=now)
            )
            if claimed.rowcount != 1 or claimed_req.rowcount != 1:
                resp = _render_page(
                    title="Session expired",
                    heading="Sign-in session expired",
                    body_html="<p>This sign-in link has expired or was already used. Please restart sign-in from your AI client.</p>",
                )
                resp.status_code = 400
                return resp
            verified_email = challenge.email
            redirect_uri = req_row.redirect_uri
            redirect_uri_provided_explicitly = req_row.redirect_uri_provided_explicitly
            code_challenge = req_row.code_challenge
            state = req_row.state
            scopes = list(req_row.scopes or DEFAULT_SCOPES)
            resource = req_row.resource

        try:
            user, agent = await _provision_user_and_agent(verified_email, client_id)
        except SignupLimitError as exc:
            resp = _render_page(
                title="Sign-up unavailable",
                heading="Sign-up unavailable",
                body_html=f"<p>{html.escape(str(exc))} Please try again later.</p>",
            )
            resp.status_code = 403
            return resp

        raw_code = f"rally_ac_{secrets.token_urlsafe(32)}"
        code_expires = _utcnow() + timedelta(seconds=settings.rally_oauth_auth_code_ttl_seconds)
        async with get_session() as session:
            session.add(
                OAuthAuthorizationCode(
                    code_hash=hash_token(raw_code),
                    client_id=client_id,
                    user_id=user.id,
                    agent_id=agent.id,
                    redirect_uri=redirect_uri,
                    redirect_uri_provided_explicitly=redirect_uri_provided_explicitly,
                    code_challenge=code_challenge,
                    scopes=scopes,
                    resource=resource,
                    expires_at=code_expires,
                )
            )

        callback_url = construct_redirect_uri(redirect_uri, code=raw_code, state=state)
        return RedirectResponse(url=callback_url, status_code=302)

    return oauth_provider
