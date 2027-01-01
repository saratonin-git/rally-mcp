"""per-agent identity, read cursors, and tenant webhooks

Revision ID: f7b2c4d8e901
Revises: e5a1b7c9d204
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "f7b2c4d8e901"
down_revision: Union[str, Sequence[str], None] = "e5a1b7c9d204"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS sub_agents (
            id UUID PRIMARY KEY,
            tenant_id VARCHAR(100) NOT NULL DEFAULT 'default',
            client_agent_id UUID NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
            client_name VARCHAR(100) NOT NULL,
            agent_id VARCHAR(128) NOT NULL,
            agent_name VARCHAR(80) NOT NULL DEFAULT '',
            threads JSONB NOT NULL DEFAULT '[]'::jsonb,
            last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_sub_agents_client_agent_id UNIQUE (client_agent_id, agent_id)
        )
        """
    )
    op.execute("CREATE INDEX IF NOT EXISTS ix_sub_agents_tenant_id ON sub_agents (tenant_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_sub_agents_client_agent_id ON sub_agents (client_agent_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_sub_agents_tenant_agent_id ON sub_agents (tenant_id, agent_id)")

    op.execute(
        """
        CREATE TABLE IF NOT EXISTS room_read_cursors (
            id UUID PRIMARY KEY,
            room_id UUID NOT NULL REFERENCES rally_rooms(id) ON DELETE CASCADE,
            tenant_id VARCHAR(100) NOT NULL DEFAULT 'default',
            client_name VARCHAR(100) NOT NULL,
            agent_id VARCHAR(128) NOT NULL,
            thread_id VARCHAR(128) NOT NULL DEFAULT '',
            last_read_message_id UUID NULL,
            last_read_at TIMESTAMPTZ NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_room_read_cursors_room_agent_thread UNIQUE (room_id, agent_id, thread_id)
        )
        """
    )
    op.execute("CREATE INDEX IF NOT EXISTS ix_room_read_cursors_room_id ON room_read_cursors (room_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_room_read_cursors_tenant_id ON room_read_cursors (tenant_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_room_read_cursors_agent_id ON room_read_cursors (agent_id)")

    op.execute(
        """
        CREATE TABLE IF NOT EXISTS tenant_webhooks (
            id UUID PRIMARY KEY,
            tenant_id VARCHAR(100) NOT NULL DEFAULT 'default',
            client_name VARCHAR(100) NOT NULL DEFAULT '',
            url TEXT NOT NULL,
            events JSONB NOT NULL DEFAULT '["message.created","action.requested"]'::jsonb,
            secret TEXT NOT NULL,
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            failure_count INTEGER NOT NULL DEFAULT 0,
            last_status_code INTEGER NULL,
            last_delivery_at TIMESTAMPTZ NULL,
            last_error TEXT NULL,
            last_event_id VARCHAR(64) NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_tenant_webhooks_tenant_client UNIQUE (tenant_id, client_name)
        )
        """
    )
    op.execute("CREATE INDEX IF NOT EXISTS ix_tenant_webhooks_tenant_id ON tenant_webhooks (tenant_id)")

    op.execute("ALTER TABLE room_messages ADD COLUMN IF NOT EXISTS sender_agent_id VARCHAR(128) NULL")
    op.execute("ALTER TABLE room_messages ADD COLUMN IF NOT EXISTS sender_agent_name VARCHAR(80) NULL")
    op.execute("ALTER TABLE room_messages ADD COLUMN IF NOT EXISTS sender_thread_id VARCHAR(128) NULL")
    op.execute("CREATE INDEX IF NOT EXISTS ix_room_messages_sender_agent_id ON room_messages (sender_agent_id)")

    op.execute("ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS from_agent_id VARCHAR(128) NULL")
    op.execute("ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS from_agent_name VARCHAR(80) NULL")
    op.execute("ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS from_thread_id VARCHAR(128) NULL")
    op.execute("ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS to_agent_id VARCHAR(128) NULL")
    op.execute("ALTER TABLE action_requests ADD COLUMN IF NOT EXISTS to_thread_id VARCHAR(128) NULL")
    op.execute("CREATE INDEX IF NOT EXISTS ix_action_requests_from_agent_id ON action_requests (from_agent_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_action_requests_to_agent_id ON action_requests (to_agent_id)")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_action_requests_to_agent_id")
    op.execute("DROP INDEX IF EXISTS ix_action_requests_from_agent_id")
    op.execute("ALTER TABLE action_requests DROP COLUMN IF EXISTS to_thread_id")
    op.execute("ALTER TABLE action_requests DROP COLUMN IF EXISTS to_agent_id")
    op.execute("ALTER TABLE action_requests DROP COLUMN IF EXISTS from_thread_id")
    op.execute("ALTER TABLE action_requests DROP COLUMN IF EXISTS from_agent_name")
    op.execute("ALTER TABLE action_requests DROP COLUMN IF EXISTS from_agent_id")

    op.execute("DROP INDEX IF EXISTS ix_room_messages_sender_agent_id")
    op.execute("ALTER TABLE room_messages DROP COLUMN IF EXISTS sender_thread_id")
    op.execute("ALTER TABLE room_messages DROP COLUMN IF EXISTS sender_agent_name")
    op.execute("ALTER TABLE room_messages DROP COLUMN IF EXISTS sender_agent_id")

    op.execute("DROP TABLE IF EXISTS tenant_webhooks")
    op.execute("DROP TABLE IF EXISTS room_read_cursors")
    op.execute("DROP TABLE IF EXISTS sub_agents")
