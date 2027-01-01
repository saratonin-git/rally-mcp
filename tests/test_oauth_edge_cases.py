"""Tests for OAuth redirect_uri hostname validation and concurrent first-login provisioning."""

from __future__ import annotations

import asyncio
import uuid

import pytest
from mcp.server.auth.provider import RegistrationError

from rally_mcp.db import close_db, init_db
from rally_mcp.oauth import _provision_user_and_agent, _validate_redirect_uri
from rally_mcp.models import OAuthClient
from rally_mcp.db import get_session


@pytest.mark.parametrize("uri", ["https:///callback", "http:///callback"])
def test_validate_redirect_uri_rejects_empty_hostname(uri: str) -> None:
    with pytest.raises(RegistrationError):
        _validate_redirect_uri(uri)


@pytest.mark.asyncio
async def test_concurrent_first_login_provisions_single_tenant() -> None:
    await close_db()
    await init_db()
    suffix = uuid.uuid4().hex[:8]
    email = f"race-{suffix}@example.com"
    client_id = f"cid-{suffix}"

    async with get_session() as session:
        session.add(
            OAuthClient(
                client_id=client_id,
                client_name="RaceClient",
                token_endpoint_auth_method="none",
                redirect_uris=["https://client.example.com/callback"],
                grant_types=["authorization_code", "refresh_token"],
                response_types=["code"],
                metadata_={},
            )
        )

    results = await asyncio.gather(
        _provision_user_and_agent(email, client_id),
        _provision_user_and_agent(email, client_id),
    )
    (u1, a1), (u2, a2) = results
    assert u1.id == u2.id
    assert u1.tenant_id == u2.tenant_id
    assert a1.tenant_id == a2.tenant_id == u1.tenant_id

    await close_db()
