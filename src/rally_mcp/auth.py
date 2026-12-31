"""Token generation, SHA-256 hashing, and request-scoped agent identity."""

from __future__ import annotations

import hashlib
import secrets
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal

from sqlalchemy import select

from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.models import Agent, OAuthClient, OAuthTokenRecord, OAuthUser


@dataclass(frozen=True)
class AgentInfo:
    id: uuid.UUID
    name: str
    display_name: str
    platform: str
    capabilities: tuple[str, ...]
    description: str
    tenant_id: str = "default"
    auth_method: Literal["static", "oauth"] = "static"
    user_email: str | None = None
    oauth_client_name: str | None = None


current_agent_var: ContextVar[AgentInfo | None] = ContextVar("current_agent", default=None)
current_session_id_var: ContextVar[str | None] = ContextVar("current_session_id", default=None)


def generate_token() -> str:
    """Generate a high-entropy opaque bearer/URL token."""
    return f"amcp_{secrets.token_urlsafe(32)}"


def hash_token(token: str) -> str:
    """Return the SHA-256 hex digest of a raw token."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _agent_to_info(
    agent: Agent,
    *,
    auth_method: Literal["static", "oauth"] = "static",
    user_email: str | None = None,
    oauth_client_name: str | None = None,
) -> AgentInfo:
    return AgentInfo(
        id=agent.id,
        name=agent.name,
        display_name=agent.display_name,
        platform=agent.platform,
        capabilities=tuple(agent.capabilities or ()),
        description=agent.description or "",
        tenant_id=agent.tenant_id or "default",
        auth_method=auth_method,
        user_email=user_email,
        oauth_client_name=oauth_client_name,
    )


async def authenticate_token(token: str) -> AgentInfo | None:
    """Look up an agent by static bearer/URL token or (when enabled) OAuth access token."""
    if not token:
        return None
    digest = hash_token(token)
    now = datetime.now(timezone.utc)

    async with get_session() as session:
        # 1. Existing static bearer/URL tokens keep working unconditionally.
        stmt = select(Agent).where(Agent.token_hash == digest)
        agent = (await session.execute(stmt)).scalar_one_or_none()
        if agent is not None:
            agent.last_seen_at = now
            return _agent_to_info(agent, auth_method="static")

        # 2. OAuth 2.1 access tokens (when self-serve OAuth is enabled).
        if not settings.rally_oauth_enabled:
            return None

        oauth_stmt = (
            select(Agent, OAuthUser.email, OAuthClient.client_name)
            .join(OAuthTokenRecord, OAuthTokenRecord.agent_id == Agent.id)
            .join(OAuthUser, OAuthUser.id == OAuthTokenRecord.user_id)
            .outerjoin(OAuthClient, OAuthClient.client_id == OAuthTokenRecord.client_id)
            .where(
                OAuthTokenRecord.token_hash == digest,
                OAuthTokenRecord.token_type == "access",
                OAuthTokenRecord.revoked_at.is_(None),
                OAuthTokenRecord.expires_at > now,
            )
        )
        row = (await session.execute(oauth_stmt)).first()
        if row is None:
            return None
        oauth_agent, user_email, client_name = row
        oauth_agent.last_seen_at = now
        return _agent_to_info(
            oauth_agent,
            auth_method="oauth",
            user_email=user_email,
            oauth_client_name=client_name,
        )


def require_current_agent() -> AgentInfo:
    """Return the authenticated agent for the active MCP tool call."""
    agent = current_agent_var.get()
    if agent is None:
        raise RuntimeError("No authenticated agent in request context")
    return agent


def get_current_session_id() -> str | None:
    """Return the Mcp-Session-Id header value for the active MCP request, if present."""
    return current_session_id_var.get()
