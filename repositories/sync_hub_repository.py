from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional
from sqlalchemy import select, func, or_

from core.db.repository import Repository
from modules.melodi_sync_hub.models import (
    EdgeNodeModel,
    SyncCursorModel,
    SyncDlqModel,
    SyncEventModel,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class SyncHubRepository(Repository):
    """Accès données pour les nœuds Edge, le journal d'événements, les curseurs et la DLQ."""

    # --- Nœuds Edge ---

    async def list_nodes(
        self,
        *,
        query: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[EdgeNodeModel], int]:
        async with self.get_read_session() as session:
            stmt = select(EdgeNodeModel)
            count_stmt = select(func.count(EdgeNodeModel.id))
            if query:
                pattern = f"%{query.strip()}%"
                cond = or_(
                    EdgeNodeModel.node_code.ilike(pattern),
                    EdgeNodeModel.name.ilike(pattern),
                )
                stmt = stmt.where(cond)
                count_stmt = count_stmt.where(cond)
            if status:
                stmt = stmt.where(EdgeNodeModel.status == status)
                count_stmt = count_stmt.where(EdgeNodeModel.status == status)
            stmt = stmt.order_by(EdgeNodeModel.created_at.desc()).limit(limit).offset(offset)
            rows = (await session.execute(stmt)).scalars().all()
            total = int((await session.execute(count_stmt)).scalar() or 0)
            return list(rows), total

    async def get_node_by_id(self, node_id: str) -> Optional[EdgeNodeModel]:
        async with self.get_read_session() as session:
            return await session.get(EdgeNodeModel, node_id)

    async def get_node_by_code(self, node_code: str) -> Optional[EdgeNodeModel]:
        async with self.get_read_session() as session:
            stmt = select(EdgeNodeModel).where(EdgeNodeModel.node_code == node_code)
            return (await session.execute(stmt)).scalars().first()

    async def get_node_by_token_hash(self, token_hash: str) -> Optional[EdgeNodeModel]:
        async with self.get_read_session() as session:
            stmt = select(EdgeNodeModel).where(EdgeNodeModel.token_hash == token_hash)
            return (await session.execute(stmt)).scalars().first()

    async def save_node(self, node: EdgeNodeModel) -> EdgeNodeModel:
        async with self.get_session() as session:
            merged = await session.merge(node)
            await session.commit()
            await session.refresh(merged)
            return merged

    async def delete_node(self, node_id: str) -> bool:
        async with self.get_session() as session:
            obj = await session.get(EdgeNodeModel, node_id)
            if not obj:
                return False
            await session.delete(obj)
            await session.commit()
            return True

    async def clear_branch_reference(self, branch_id: str) -> int:
        """Applique SET_NULL (chaîne vide) sur branch_id lors d'un before_delete de melodi_branches."""
        async with self.get_session() as session:
            stmt = select(EdgeNodeModel).where(EdgeNodeModel.branch_id == branch_id)
            nodes = (await session.execute(stmt)).scalars().all()
            for node in nodes:
                node.branch_id = ""
                node.updated_at = _utc_now()
            await session.commit()
            return len(nodes)

    # --- Journal d'événements ---

    async def get_event_by_event_id(self, event_id: str) -> Optional[SyncEventModel]:
        async with self.get_read_session() as session:
            stmt = select(SyncEventModel).where(SyncEventModel.event_id == event_id)
            return (await session.execute(stmt)).scalars().first()

    async def append_event(self, event: SyncEventModel) -> tuple[SyncEventModel, bool]:
        """Insère un événement de façon idempotente. Retourne (event, created)."""
        async with self.get_session() as session:
            existing = (
                await session.execute(
                    select(SyncEventModel).where(SyncEventModel.event_id == event.event_id)
                )
            ).scalars().first()
            if existing is not None:
                return existing, False
            session.add(event)
            await session.commit()
            await session.refresh(event)
            return event, True

    async def get_max_seq_id(self) -> int:
        async with self.get_read_session() as session:
            val = (await session.execute(select(func.max(SyncEventModel.seq_id)))).scalar()
            return int(val or 0)

    async def pull_downlink_events(
        self,
        *,
        node_id: str,
        since_seq_id: int = 0,
        limit: int = 100,
        topics: Optional[list[str]] = None,
    ) -> list[SyncEventModel]:
        async with self.get_read_session() as session:
            stmt = (
                select(SyncEventModel)
                .where(SyncEventModel.direction == "downlink")
                .where(SyncEventModel.seq_id > since_seq_id)
                .where(or_(SyncEventModel.target_node_id == "", SyncEventModel.target_node_id == node_id))
            )
            if topics:
                stmt = stmt.where(SyncEventModel.topic.in_(topics))
            stmt = stmt.order_by(SyncEventModel.seq_id.asc()).limit(limit)
            return list((await session.execute(stmt)).scalars().all())

    async def list_events(
        self,
        *,
        topic: Optional[str] = None,
        direction: Optional[str] = None,
        node_id: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[SyncEventModel], int]:
        async with self.get_read_session() as session:
            stmt = select(SyncEventModel)
            count_stmt = select(func.count(SyncEventModel.seq_id))
            if topic:
                stmt = stmt.where(SyncEventModel.topic == topic)
                count_stmt = count_stmt.where(SyncEventModel.topic == topic)
            if direction:
                stmt = stmt.where(SyncEventModel.direction == direction)
                count_stmt = count_stmt.where(SyncEventModel.direction == direction)
            if node_id:
                cond = or_(
                    SyncEventModel.source_node_id == node_id,
                    SyncEventModel.target_node_id == node_id,
                )
                stmt = stmt.where(cond)
                count_stmt = count_stmt.where(cond)
            stmt = stmt.order_by(SyncEventModel.seq_id.desc()).limit(limit).offset(offset)
            rows = (await session.execute(stmt)).scalars().all()
            total = int((await session.execute(count_stmt)).scalar() or 0)
            return list(rows), total

    # --- Curseurs ---

    async def upsert_cursor(self, node_id: str, topic: str, seq_id: int) -> SyncCursorModel:
        cursor_id = f"{node_id}::{topic}"
        async with self.get_session() as session:
            existing = await session.get(SyncCursorModel, cursor_id)
            if existing is None:
                existing = SyncCursorModel(
                    id=cursor_id,
                    node_id=node_id,
                    topic=topic,
                    last_acked_seq_id=seq_id,
                    updated_at=_utc_now(),
                )
                session.add(existing)
            else:
                if seq_id > existing.last_acked_seq_id:
                    existing.last_acked_seq_id = seq_id
                existing.updated_at = _utc_now()
            await session.commit()
            await session.refresh(existing)
            return existing

    # --- Dead Letter Queue (DLQ) ---

    async def save_dlq(self, entry: SyncDlqModel) -> SyncDlqModel:
        async with self.get_session() as session:
            merged = await session.merge(entry)
            await session.commit()
            await session.refresh(merged)
            return merged

    async def get_dlq_by_id(self, dlq_id: str) -> Optional[SyncDlqModel]:
        async with self.get_read_session() as session:
            return await session.get(SyncDlqModel, dlq_id)

    async def list_dlq(
        self,
        *,
        status: Optional[str] = None,
        node_id: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[SyncDlqModel], int]:
        async with self.get_read_session() as session:
            stmt = select(SyncDlqModel)
            count_stmt = select(func.count(SyncDlqModel.id))
            if status:
                stmt = stmt.where(SyncDlqModel.status == status)
                count_stmt = count_stmt.where(SyncDlqModel.status == status)
            if node_id:
                stmt = stmt.where(SyncDlqModel.node_id == node_id)
                count_stmt = count_stmt.where(SyncDlqModel.node_id == node_id)
            stmt = stmt.order_by(SyncDlqModel.created_at.desc()).limit(limit).offset(offset)
            rows = (await session.execute(stmt)).scalars().all()
            total = int((await session.execute(count_stmt)).scalar() or 0)
            return list(rows), total

    async def get_stats(self, online_cutoff: datetime) -> dict[str, Any]:
        async with self.get_read_session() as session:
            total_nodes = int((await session.execute(select(func.count(EdgeNodeModel.id)))).scalar() or 0)
            active_nodes = int(
                (
                    await session.execute(
                        select(func.count(EdgeNodeModel.id)).where(EdgeNodeModel.status == "active")
                    )
                ).scalar()
                or 0
            )
            online_nodes = int(
                (
                    await session.execute(
                        select(func.count(EdgeNodeModel.id))
                        .where(EdgeNodeModel.status == "active")
                        .where(EdgeNodeModel.last_seen_at >= online_cutoff)
                    )
                ).scalar()
                or 0
            )
            open_dlq = int(
                (
                    await session.execute(
                        select(func.count(SyncDlqModel.id)).where(SyncDlqModel.status == "open")
                    )
                ).scalar()
                or 0
            )
            total_events = int((await session.execute(select(func.count(SyncEventModel.seq_id)))).scalar() or 0)
            max_seq = int((await session.execute(select(func.max(SyncEventModel.seq_id)))).scalar() or 0)
            return {
                "total_nodes": total_nodes,
                "active_nodes": active_nodes,
                "online_nodes": online_nodes,
                "open_dlq": open_dlq,
                "total_events": total_events,
                "max_seq_id": max_seq,
            }
