"""Migration initiale idempotente pour melodi_sync_hub."""

from __future__ import annotations

from sqlalchemy import text
from modules.melodi_sync_hub.config import MelodiSyncHubTables


async def upgrade(session) -> None:
    """Crée les tables et index de melodi_sync_hub de manière idempotente (PostgreSQL)."""
    t_nodes = MelodiSyncHubTables.NODES
    t_events = MelodiSyncHubTables.EVENTS
    t_cursors = MelodiSyncHubTables.CURSORS
    t_dlq = MelodiSyncHubTables.DLQ

    statements = [
        f"""
        CREATE TABLE IF NOT EXISTS {t_nodes} (
            id VARCHAR(64) PRIMARY KEY,
            node_code VARCHAR(64) NOT NULL UNIQUE,
            name VARCHAR(180) NOT NULL,
            branch_id VARCHAR(64) NOT NULL DEFAULT '',
            token_hash VARCHAR(128) NOT NULL,
            status VARCHAR(32) NOT NULL DEFAULT 'active',
            app_version VARCHAR(64) NOT NULL DEFAULT '',
            last_push_seq INTEGER NOT NULL DEFAULT 0,
            last_pull_seq INTEGER NOT NULL DEFAULT 0,
            last_seen_at TIMESTAMPTZ NULL,
            metadata_json TEXT NOT NULL DEFAULT '{{}}',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        f"CREATE INDEX IF NOT EXISTS idx_{t_nodes}_status ON {t_nodes} (status)",
        f"CREATE INDEX IF NOT EXISTS idx_{t_nodes}_branch_id ON {t_nodes} (branch_id)",
        f"""
        CREATE TABLE IF NOT EXISTS {t_events} (
            seq_id SERIAL PRIMARY KEY,
            event_id VARCHAR(64) NOT NULL UNIQUE,
            topic VARCHAR(128) NOT NULL,
            direction VARCHAR(16) NOT NULL,
            source_node_id VARCHAR(64) NOT NULL DEFAULT 'central',
            target_node_id VARCHAR(64) NOT NULL DEFAULT '',
            entity_type VARCHAR(96) NOT NULL DEFAULT '',
            entity_id VARCHAR(128) NOT NULL DEFAULT '',
            idempotency_key VARCHAR(160) NOT NULL DEFAULT '',
            payload_json TEXT NOT NULL DEFAULT '{{}}',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        f"CREATE INDEX IF NOT EXISTS idx_{t_events}_topic_seq ON {t_events} (topic, seq_id)",
        f"CREATE INDEX IF NOT EXISTS idx_{t_events}_dir_target_seq ON {t_events} (direction, target_node_id, seq_id)",
        f"""
        CREATE TABLE IF NOT EXISTS {t_cursors} (
            id VARCHAR(196) PRIMARY KEY,
            node_id VARCHAR(64) NOT NULL,
            topic VARCHAR(128) NOT NULL,
            last_acked_seq_id INTEGER NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        f"CREATE INDEX IF NOT EXISTS idx_{t_cursors}_node_topic ON {t_cursors} (node_id, topic)",
        f"""
        CREATE TABLE IF NOT EXISTS {t_dlq} (
            id VARCHAR(64) PRIMARY KEY,
            event_id VARCHAR(64) NOT NULL,
            node_id VARCHAR(64) NOT NULL,
            topic VARCHAR(128) NOT NULL,
            entity_type VARCHAR(96) NOT NULL DEFAULT '',
            entity_id VARCHAR(128) NOT NULL DEFAULT '',
            payload_json TEXT NOT NULL DEFAULT '{{}}',
            error_code VARCHAR(96) NOT NULL DEFAULT 'sync_hub.handler_failed',
            error_message TEXT NOT NULL DEFAULT '',
            attempts INTEGER NOT NULL DEFAULT 1,
            status VARCHAR(32) NOT NULL DEFAULT 'open',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        f"CREATE INDEX IF NOT EXISTS idx_{t_dlq}_status_node ON {t_dlq} (status, node_id)",
    ]
    for stmt in statements:
        await session.execute(text(stmt))
