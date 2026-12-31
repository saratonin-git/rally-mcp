"""add oauth self-serve sign-in tables

Revision ID: a8f4c1e2b901
Revises: d34305ff4dbc
Create Date: 2026-12-30 22:50:00.000000

"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "a8f4c1e2b901"
down_revision: Union[str, Sequence[str], None] = "d34305ff4dbc"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add additive-only tables for OAuth 2.1 self-serve sign-in."""
    op.create_table(
        "oauth_users",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("email", sa.String(length=320), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_login_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_oauth_users_email", "oauth_users", ["email"], unique=True)
    op.create_index("ix_oauth_users_tenant_id", "oauth_users", ["tenant_id"], unique=True)

    op.create_table(
        "oauth_clients",
        sa.Column("client_id", sa.String(length=128), primary_key=True, nullable=False),
        sa.Column("client_name", sa.String(length=200), nullable=False, server_default="MCP Client"),
        sa.Column("client_secret", sa.String(length=256), nullable=True),
        sa.Column("client_secret_expires_at", sa.Integer(), nullable=True),
        sa.Column("client_id_issued_at", sa.Integer(), nullable=True),
        sa.Column("token_endpoint_auth_method", sa.String(length=64), nullable=False, server_default="none"),
        sa.Column("redirect_uris", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("grant_types", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("response_types", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("scope", sa.Text(), nullable=True),
        sa.Column("metadata", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "oauth_client_agents",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column(
            "user_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("oauth_users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "client_id",
            sa.String(length=128),
            sa.ForeignKey("oauth_clients.client_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "agent_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("agents.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("user_id", "client_id", name="uq_oauth_client_agents_user_client"),
    )
    op.create_index("ix_oauth_client_agents_agent_id", "oauth_client_agents", ["agent_id"], unique=False)

    op.create_table(
        "oauth_auth_requests",
        sa.Column("tx_id", sa.String(length=128), primary_key=True, nullable=False),
        sa.Column(
            "client_id",
            sa.String(length=128),
            sa.ForeignKey("oauth_clients.client_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("redirect_uri", sa.Text(), nullable=False),
        sa.Column("redirect_uri_provided_explicitly", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("code_challenge", sa.String(length=256), nullable=False),
        sa.Column("state", sa.Text(), nullable=True),
        sa.Column("scopes", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("resource", sa.Text(), nullable=True),
        sa.Column("csrf_token", sa.String(length=128), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_oauth_auth_requests_expires_at", "oauth_auth_requests", ["expires_at"], unique=False)

    op.create_table(
        "oauth_otp_challenges",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column(
            "tx_id",
            sa.String(length=128),
            sa.ForeignKey("oauth_auth_requests.tx_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("email", sa.String(length=320), nullable=False),
        sa.Column("code_hash", sa.String(length=64), nullable=False),
        sa.Column("request_ip", sa.String(length=64), nullable=False, server_default=""),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="5"),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_oauth_otp_challenges_email_created", "oauth_otp_challenges", ["email", "created_at"], unique=False)
    op.create_index("ix_oauth_otp_challenges_ip_created", "oauth_otp_challenges", ["request_ip", "created_at"], unique=False)
    op.create_index("ix_oauth_otp_challenges_tx_id", "oauth_otp_challenges", ["tx_id"], unique=False)

    op.create_table(
        "oauth_authorization_codes",
        sa.Column("code_hash", sa.String(length=64), primary_key=True, nullable=False),
        sa.Column(
            "client_id",
            sa.String(length=128),
            sa.ForeignKey("oauth_clients.client_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "user_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("oauth_users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "agent_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("agents.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("redirect_uri", sa.Text(), nullable=False),
        sa.Column("redirect_uri_provided_explicitly", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("code_challenge", sa.String(length=256), nullable=False),
        sa.Column("scopes", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("resource", sa.Text(), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_oauth_authorization_codes_expires_at", "oauth_authorization_codes", ["expires_at"], unique=False)

    op.create_table(
        "oauth_tokens",
        sa.Column("token_hash", sa.String(length=64), primary_key=True, nullable=False),
        sa.Column("token_type", sa.String(length=16), nullable=False),
        sa.Column(
            "client_id",
            sa.String(length=128),
            sa.ForeignKey("oauth_clients.client_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "user_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("oauth_users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "agent_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("agents.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("scopes", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("resource", sa.Text(), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_oauth_tokens_agent_id", "oauth_tokens", ["agent_id"], unique=False)
    op.create_index("ix_oauth_tokens_user_client", "oauth_tokens", ["user_id", "client_id"], unique=False)
    op.create_index("ix_oauth_tokens_expires_at", "oauth_tokens", ["expires_at"], unique=False)


def downgrade() -> None:
    """Drop OAuth 2.1 self-serve sign-in tables."""
    op.drop_table("oauth_tokens")
    op.drop_table("oauth_authorization_codes")
    op.drop_table("oauth_otp_challenges")
    op.drop_table("oauth_auth_requests")
    op.drop_table("oauth_client_agents")
    op.drop_table("oauth_clients")
    op.drop_table("oauth_users")
