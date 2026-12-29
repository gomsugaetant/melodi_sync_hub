from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.error_tracking import MelodiBusinessError
from core.service import Service
from modules.melodi_sync_hub.config import MelodiSyncHubConfig
from modules.melodi_sync_hub.models import EdgeNodeModel, SyncDlqModel, SyncEventModel
from modules.melodi_sync_hub.repositories import SyncHubRepository
from modules.melodi_sync_hub.services.topic_registry import HubTopicRegistry


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class BrokerService(Service):
    """Moteur de courtage d'événements (Push idempotent, Pull par curseur, Snapshot et DLQ)."""

    def __init__(self, module, registry: Optional[HubTopicRegistry] = None) -> None:
        super().__init__(module)
        self.repo = SyncHubRepository(module)
        self.registry = registry or getattr(module, "topic_registry", None) or HubTopicRegistry()

    @staticmethod
    def serialize_event(event: SyncEventModel) -> dict[str, Any]:
        try:
            payload = json.loads(event.payload_json or "{}")
        except Exception:
            payload = {}
        return {
            "seq_id": int(event.seq_id),
            "event_id": event.event_id,
            "topic": event.topic,
            "direction": event.direction,
            "source_node_id": event.source_node_id,
            "target_node_id": event.target_node_id or None,
            "entity_type": event.entity_type,
            "entity_id": event.entity_id,
            "idempotency_key": event.idempotency_key,
            "payload": payload,
            "created_at": event.created_at.isoformat() if event.created_at else None,
        }

    @staticmethod
    def serialize_dlq(entry: SyncDlqModel) -> dict[str, Any]:
        try:
            payload = json.loads(entry.payload_json or "{}")
        except Exception:
            payload = {}
        return {
            "id": entry.id,
            "event_id": entry.event_id,
            "node_id": entry.node_id,
            "topic": entry.topic,
            "entity_type": entry.entity_type,
            "entity_id": entry.entity_id,
            "payload": payload,
            "error_code": entry.error_code,
            "error_message": entry.error_message,
            "attempts": int(entry.attempts or 1),
            "status": entry.status,
            "created_at": entry.created_at.isoformat() if entry.created_at else None,
            "updated_at": entry.updated_at.isoformat() if entry.updated_at else None,
        }

    async def ingest_push(self, node: EdgeNodeModel, events: list[dict[str, Any]]) -> dict[str, Any]:
        """Ingère un batch d'événements montants d'une boutique dans l'ordre causal local."""
        if not isinstance(events, list):
            raise MelodiBusinessError(
                "Le champ 'events' doit être une liste d'événements.",
                code="melodi_sync_hub.invalid_push_payload",
                http_status=400,
            )

        ordered_events = sorted(events, key=lambda e: int(e.get("local_seq", 0) or 0))
        accepted_ids: list[str] = []
        duplicate_ids: list[str] = []
        failed_ids: list[str] = []
        highest_local_seq = int(node.last_push_seq or 0)

        for raw in ordered_events:
            event_id = str(raw.get("event_id") or "").strip() or str(uuid.uuid4())
            topic = str(raw.get("topic") or "").strip()
            local_seq = int(raw.get("local_seq", 0) or 0)
            if not topic:
                failed_ids.append(event_id)
                continue

            entity_type = str(raw.get("entity_type") or "").strip()
            entity_id = str(raw.get("entity_id") or "").strip()
            idempotency_key = str(raw.get("idempotency_key") or event_id).strip()
            payload_obj = raw.get("payload") if isinstance(raw.get("payload"), dict) else {}

            event_model = SyncEventModel(
                event_id=event_id,
                topic=topic,
                direction="uplink",
                source_node_id=node.id,
                target_node_id="",
                entity_type=entity_type,
                entity_id=entity_id,
                idempotency_key=idempotency_key,
                payload_json=json.dumps(payload_obj, ensure_ascii=False, default=str),
            )
            saved_event, created = await self.repo.append_event(event_model)
            if not created:
                duplicate_ids.append(event_id)
                if local_seq > highest_local_seq:
                    highest_local_seq = local_seq
                continue

            envelope = {
                "seq_id": int(saved_event.seq_id),
                "event_id": event_id,
                "topic": topic,
                "node_id": node.id,
                "node_code": node.node_code,
                "branch_id": node.branch_id,
                "entity_type": entity_type,
                "entity_id": entity_id,
                "idempotency_key": idempotency_key,
                "payload": payload_obj,
            }

            try:
                await self._dispatch_uplink_envelope(topic, envelope)
                accepted_ids.append(event_id)
                if local_seq > highest_local_seq:
                    highest_local_seq = local_seq
            except Exception as exc:
                failed_ids.append(event_id)
                await self._enqueue_dlq(node.id, envelope, exc)

        node.last_push_seq = highest_local_seq
        node.last_seen_at = _utc_now()
        node.updated_at = _utc_now()
        await self.repo.save_node(node)

        server_seq_id = await self.repo.get_max_seq_id()
        return {
            "accepted_ids": accepted_ids,
            "duplicate_ids": duplicate_ids,
            "failed_ids": failed_ids,
            "server_seq_id": server_seq_id,
        }

    async def _dispatch_uplink_envelope(self, topic: str, envelope: dict[str, Any]) -> None:
        await self.registry.dispatch_uplink(topic, envelope)
        event_bus = getattr(self.app, "event_bus", None)
        if event_bus:
            await event_bus.publish("melodi_sync_hub", f"uplink.{topic}", envelope)

    async def _enqueue_dlq(self, node_id: str, envelope: dict[str, Any], exc: Exception) -> None:
        entry = SyncDlqModel(
            id=str(uuid.uuid4()),
            event_id=str(envelope.get("event_id") or ""),
            node_id=node_id,
            topic=str(envelope.get("topic") or ""),
            entity_type=str(envelope.get("entity_type") or ""),
            entity_id=str(envelope.get("entity_id") or ""),
            payload_json=json.dumps(envelope.get("payload") or {}, ensure_ascii=False, default=str),
            error_code=getattr(exc, "code", "melodi_sync_hub.handler_failed"),
            error_message=str(exc),
            attempts=1,
            status="open",
        )
        await self.repo.save_dlq(entry)
        err_tracker = getattr(self.app, "error_tracker", None)
        if err_tracker:
            await err_tracker.capture_exception(
                exc,
                code="melodi_sync_hub.uplink_handler_failed",
                context={"topic": entry.topic, "node_id": node_id, "event_id": entry.event_id},
            )

    async def publish_downlink(
        self,
        *,
        topic: str,
        entity_type: str,
        entity_id: str,
        payload: dict[str, Any],
        target_node_id: Optional[str] = None,
        event_id: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> dict[str, Any]:
        """Publie un événement descendant (Central -> toutes les boutiques ou une boutique précise)."""
        clean_topic = str(topic or "").strip()
        if not clean_topic:
            raise MelodiBusinessError("Topic downlink obligatoire.", code="melodi_sync_hub.topic_required", http_status=400)

        ev_id = str(event_id or "").strip() or str(uuid.uuid4())
        event = SyncEventModel(
            event_id=ev_id,
            topic=clean_topic,
            direction="downlink",
            source_node_id="central",
            target_node_id=str(target_node_id or "").strip(),
            entity_type=str(entity_type or "").strip(),
            entity_id=str(entity_id or "").strip(),
            idempotency_key=str(idempotency_key or ev_id).strip(),
            payload_json=json.dumps(payload or {}, ensure_ascii=False, default=str),
        )
        saved, _ = await self.repo.append_event(event)
        return self.serialize_event(saved)

    async def pull_downlink(
        self,
        node: EdgeNodeModel,
        *,
        since_seq_id: int = 0,
        limit: int = MelodiSyncHubConfig.DEFAULT_PULL_LIMIT,
        topics: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        """Retourne les événements descendants après `since_seq_id` pour un nœud Edge."""
        clamped_limit = min(MelodiSyncHubConfig.MAX_PULL_LIMIT, max(1, int(limit or 100)))
        rows = await self.repo.pull_downlink_events(
            node_id=node.id,
            since_seq_id=max(0, int(since_seq_id or 0)),
            limit=clamped_limit + 1,
            topics=topics,
        )
        has_more = len(rows) > clamped_limit
        page_rows = rows[:clamped_limit]
        next_seq_id = int(page_rows[-1].seq_id) if page_rows else max(0, int(since_seq_id or 0))

        if next_seq_id > int(node.last_pull_seq or 0):
            node.last_pull_seq = next_seq_id
        node.last_seen_at = _utc_now()
        node.updated_at = _utc_now()
        await self.repo.save_node(node)

        if topics:
            for t in topics:
                await self.repo.upsert_cursor(node.id, t, next_seq_id)
        else:
            await self.repo.upsert_cursor(node.id, "*", next_seq_id)

        return {
            "events": [self.serialize_event(r) for r in page_rows],
            "next_seq_id": next_seq_id,
            "has_more": has_more,
        }

    async def build_snapshot(self, node: EdgeNodeModel, *, topics: Optional[list[str]] = None) -> dict[str, Any]:
        """Construit un snapshot initial pour hydrater une nouvelle boutique à un `snapshot_seq_id` donné."""
        snapshot_seq_id = await self.repo.get_max_seq_id()
        requested = topics or self.registry.list_registered_topics()["snapshot"]
        context = {"node_id": node.id, "node_code": node.node_code, "branch_id": node.branch_id}
        data_by_topic: dict[str, list[dict[str, Any]]] = {}
        for topic in requested:
            data_by_topic[topic] = await self.registry.collect_snapshot(topic, context)
        node.last_seen_at = _utc_now()
        if snapshot_seq_id > int(node.last_pull_seq or 0):
            node.last_pull_seq = snapshot_seq_id
        await self.repo.save_node(node)
        return {
            "snapshot_seq_id": snapshot_seq_id,
            "topics": data_by_topic,
        }

    async def list_events(
        self,
        *,
        topic: Optional[str] = None,
        direction: Optional[str] = None,
        node_id: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        rows, total = await self.repo.list_events(
            topic=topic, direction=direction, node_id=node_id, limit=limit, offset=offset
        )
        return {
            "items": [self.serialize_event(r) for r in rows],
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    async def list_dlq(
        self,
        *,
        status: Optional[str] = None,
        node_id: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        rows, total = await self.repo.list_dlq(status=status, node_id=node_id, limit=limit, offset=offset)
        return {
            "items": [self.serialize_dlq(r) for r in rows],
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    async def retry_dlq(self, dlq_id: str) -> dict[str, Any]:
        entry = await self.repo.get_dlq_by_id(dlq_id)
        if not entry:
            raise MelodiBusinessError("Entrée DLQ introuvable.", code="melodi_sync_hub.dlq_not_found", http_status=404)
        try:
            payload = json.loads(entry.payload_json or "{}")
        except Exception:
            payload = {}
        envelope = {
            "event_id": entry.event_id,
            "topic": entry.topic,
            "node_id": entry.node_id,
            "entity_type": entry.entity_type,
            "entity_id": entry.entity_id,
            "payload": payload,
            "is_dlq_retry": True,
        }
        entry.attempts = int(entry.attempts or 1) + 1
        try:
            await self._dispatch_uplink_envelope(entry.topic, envelope)
            entry.status = "resolved"
            entry.error_message = ""
        except Exception as exc:
            entry.status = "open"
            entry.error_message = str(exc)
        entry.updated_at = _utc_now()
        saved = await self.repo.save_dlq(entry)
        return self.serialize_dlq(saved)

    async def resolve_dlq(self, dlq_id: str) -> dict[str, Any]:
        entry = await self.repo.get_dlq_by_id(dlq_id)
        if not entry:
            raise MelodiBusinessError("Entrée DLQ introuvable.", code="melodi_sync_hub.dlq_not_found", http_status=404)
        entry.status = "resolved"
        entry.updated_at = _utc_now()
        saved = await self.repo.save_dlq(entry)
        return self.serialize_dlq(saved)

    async def get_stats(self) -> dict[str, Any]:
        cutoff = _utc_now() - timedelta(seconds=MelodiSyncHubConfig.ONLINE_THRESHOLD_SECONDS)
        stats = await self.repo.get_stats(cutoff)
        stats["registered_topics"] = self.registry.list_registered_topics()
        return stats
