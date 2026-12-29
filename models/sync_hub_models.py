from __future__ import annotations

from datetime import datetime, timezone
from core.orm.model import BaseModel, Mapped, mapped_column, String, Text, Integer, DateTime
from modules.melodi_sync_hub.config import MelodiSyncHubTables


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class EdgeNodeModel(BaseModel):
    """Nœud MELODI Edge (boutique/succursale) enregistré sur le serveur central."""

    __tablename__ = MelodiSyncHubTables.NODES

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    node_code: Mapped[str] = mapped_column(String(64), unique=True, index=True, nullable=False)
    name: Mapped[str] = mapped_column(String(180), index=True, nullable=False)
    branch_id: Mapped[str] = mapped_column(String(64), default="", index=True, nullable=False)
    token_hash: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="active", index=True, nullable=False)
    app_version: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    last_push_seq: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_pull_seq: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    metadata_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now, onupdate=_utc_now, nullable=False)


class SyncEventModel(BaseModel):
    """Journal append-only d'événements de synchronisation (uplink et downlink)."""

    __tablename__ = MelodiSyncHubTables.EVENTS

    seq_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String(64), unique=True, index=True, nullable=False)
    topic: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    direction: Mapped[str] = mapped_column(String(16), index=True, nullable=False)  # uplink | downlink
    source_node_id: Mapped[str] = mapped_column(String(64), default="central", index=True, nullable=False)
    target_node_id: Mapped[str] = mapped_column(String(64), default="", index=True, nullable=False)
    entity_type: Mapped[str] = mapped_column(String(96), default="", nullable=False)
    entity_id: Mapped[str] = mapped_column(String(128), default="", index=True, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(160), default="", index=True, nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now, index=True, nullable=False)


class SyncCursorModel(BaseModel):
    """Curseur de lecture (offset) d'un nœud Edge par topic."""

    __tablename__ = MelodiSyncHubTables.CURSORS

    id: Mapped[str] = mapped_column(String(196), primary_key=True)  # "<node_id>::<topic>"
    node_id: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    topic: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    last_acked_seq_id: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now, onupdate=_utc_now, nullable=False)


class SyncDlqModel(BaseModel):
    """Dead Letter Queue : événements en échec isolés pour rejeu ou résolution manuelle."""

    __tablename__ = MelodiSyncHubTables.DLQ

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    node_id: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    topic: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    entity_type: Mapped[str] = mapped_column(String(96), default="", nullable=False)
    entity_id: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    error_code: Mapped[str] = mapped_column(String(96), default="sync_hub.handler_failed", nullable=False)
    error_message: Mapped[str] = mapped_column(Text, default="", nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="open", index=True, nullable=False)  # open | resolved
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now, onupdate=_utc_now, nullable=False)
