"""lobby intro markers and peer presence indexes

Revision ID: a1c9e7b3d502
Revises: f7b2c4d8e901
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "a1c9e7b3d502"
down_revision: Union[str, Sequence[str], None] = "f7b2c4d8e901"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TABLE agents ADD COLUMN IF NOT EXISTS lobby_intro_at TIMESTAMPTZ")
    op.execute("ALTER TABLE sub_agents ADD COLUMN IF NOT EXISTS lobby_intro_at TIMESTAMPTZ")
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_sub_agents_tenant_last_seen ON sub_agents (tenant_id, last_seen_at DESC)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_agents_tenant_last_seen ON agents (tenant_id, last_seen_at DESC)"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_agents_tenant_last_seen")
    op.execute("DROP INDEX IF EXISTS ix_sub_agents_tenant_last_seen")
    op.execute("ALTER TABLE sub_agents DROP COLUMN IF EXISTS lobby_intro_at")
    op.execute("ALTER TABLE agents DROP COLUMN IF EXISTS lobby_intro_at")
