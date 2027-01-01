"""add tool_usage_daily

Revision ID: e5a1b7c9d204
Revises: c3d7e9a1f542
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "e5a1b7c9d204"
down_revision: Union[str, Sequence[str], None] = "c3d7e9a1f542"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # IF NOT EXISTS because app startup (init_db) creates tables from the models.
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS tool_usage_daily (
            date DATE NOT NULL,
            tenant_id VARCHAR(100) NOT NULL,
            client_name VARCHAR(100) NOT NULL,
            tool_name VARCHAR(100) NOT NULL,
            calls BIGINT NOT NULL DEFAULT 0,
            errors BIGINT NOT NULL DEFAULT 0,
            total_ms BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (date, tenant_id, client_name, tool_name)
        )
        """
    )
    op.execute("CREATE INDEX IF NOT EXISTS ix_tool_usage_daily_date ON tool_usage_daily (date)")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_tool_usage_daily_date")
    op.execute("DROP TABLE IF EXISTS tool_usage_daily")
