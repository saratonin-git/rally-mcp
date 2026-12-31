"""add token families and client registration IP

Revision ID: c3d7e9a1f542
Revises: a8f4c1e2b901
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "c3d7e9a1f542"
down_revision: Union[str, Sequence[str], None] = "a8f4c1e2b901"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # IF NOT EXISTS because app startup (init_db) may already have added these.
    op.execute("ALTER TABLE oauth_tokens ADD COLUMN IF NOT EXISTS family_id UUID")
    op.execute("CREATE INDEX IF NOT EXISTS ix_oauth_tokens_family_id ON oauth_tokens (family_id)")
    op.execute("ALTER TABLE oauth_clients ADD COLUMN IF NOT EXISTS registration_ip VARCHAR(64)")


def downgrade() -> None:
    op.execute("ALTER TABLE oauth_clients DROP COLUMN IF EXISTS registration_ip")
    op.execute("DROP INDEX IF EXISTS ix_oauth_tokens_family_id")
    op.execute("ALTER TABLE oauth_tokens DROP COLUMN IF EXISTS family_id")
