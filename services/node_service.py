from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from core.error_tracking import MelodiBusinessError
from core.service import Service
from modules.melodi_sync_hub.config import MelodiSyncHubConfig
from modules.melodi_sync_hub.models import EdgeNodeModel
from modules.melodi_sync_hub.repositories import SyncHubRepository


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def hash_node_token(raw_token: str) -> str:
    """Calcule l'empreinte SHA-256 d'un jeton de nœud Edge."""
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


class NodeService(Service):
    """Gestion des nœuds MELODI Edge (appairage, jetons, statut et supervision)."""

    def __init__(self, module) -> None:
        super().__init__(module)
        self.repo = SyncHubRepository(module)

    @staticmethod
    def serialize_node(node: EdgeNodeModel, *, include_token: Optional[str] = None) -> dict[str, Any]:
        now = _utc_now()
        last_seen = node.last_seen_at
        if last_seen is not None and last_seen.tzinfo is None:
            last_seen = last_seen.replace(tzinfo=timezone.utc)
        is_online = bool(
            node.status == "active"
            and last_seen is not None
            and (now - last_seen) <= timedelta(seconds=MelodiSyncHubConfig.ONLINE_THRESHOLD_SECONDS)
        )
        try:
            meta = json.loads(node.metadata_json or "{}")
        except Exception:
            meta = {}
        data: dict[str, Any] = {
            "id": node.id,
            "node_code": node.node_code,
            "name": node.name,
            "branch_id": node.branch_id,
            "status": node.status,
            "is_online": is_online,
            "app_version": node.app_version,
            "last_push_seq": int(node.last_push_seq or 0),
            "last_pull_seq": int(node.last_pull_seq or 0),
            "last_seen_at": last_seen.isoformat() if last_seen else None,
            "metadata": meta,
            "created_at": node.created_at.isoformat() if node.created_at else None,
            "updated_at": node.updated_at.isoformat() if node.updated_at else None,
        }
        if include_token is not None:
            data["api_token"] = include_token
        return data

    async def list_nodes(
        self,
        *,
        query: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        rows, total = await self.repo.list_nodes(query=query, status=status, limit=limit, offset=offset)
        return {
            "items": [self.serialize_node(n) for n in rows],
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    async def create_node(self, payload: dict[str, Any], *, actor_id: Optional[str] = None) -> dict[str, Any]:
        name = str(payload.get("name") or "").strip()
        if not name:
            raise MelodiBusinessError(
                "Le nom de la boutique / du nœud Edge est obligatoire.",
                code="melodi_sync_hub.node_name_required",
                http_status=400,
            )
        raw_code = str(payload.get("node_code") or "").strip().upper()
        node_code = raw_code or f"EDGE-{uuid.uuid4().hex[:8].upper()}"

        existing = await self.repo.get_node_by_code(node_code)
        if existing is not None:
            raise MelodiBusinessError(
                f"Un nœud Edge avec le code '{node_code}' existe déjà.",
                code="melodi_sync_hub.node_code_duplicate",
                http_status=409,
            )

        raw_token = f"mledge_{secrets.token_urlsafe(32)}"
        node = EdgeNodeModel(
            id=str(uuid.uuid4()),
            node_code=node_code,
            name=name,
            branch_id=str(payload.get("branch_id") or "").strip(),
            token_hash=hash_node_token(raw_token),
            status="active",
            metadata_json=json.dumps(payload.get("metadata") or {}, ensure_ascii=False),
        )
        saved = await self.repo.save_node(node)
        await self._log_activity("melodi_sync_hub.node.created", saved.id, {"node_code": saved.node_code}, actor_id)
        return self.serialize_node(saved, include_token=raw_token)

    async def rotate_token(self, node_id: str, *, actor_id: Optional[str] = None) -> dict[str, Any]:
        node = await self.repo.get_node_by_id(node_id)
        if not node:
            raise MelodiBusinessError("Nœud Edge introuvable.", code="melodi_sync_hub.node_not_found", http_status=404)
        raw_token = f"mledge_{secrets.token_urlsafe(32)}"
        node.token_hash = hash_node_token(raw_token)
        node.updated_at = _utc_now()
        saved = await self.repo.save_node(node)
        await self._log_activity("melodi_sync_hub.node.token_rotated", saved.id, {"node_code": saved.node_code}, actor_id)
        return self.serialize_node(saved, include_token=raw_token)

    async def update_status(self, node_id: str, status: str, *, actor_id: Optional[str] = None) -> dict[str, Any]:
        clean_status = str(status or "").strip().lower()
        if clean_status not in ("active", "suspended", "revoked"):
            raise MelodiBusinessError(
                "Statut invalide (attendu : active, suspended, revoked).",
                code="melodi_sync_hub.invalid_node_status",
                http_status=400,
            )
        node = await self.repo.get_node_by_id(node_id)
        if not node:
            raise MelodiBusinessError("Nœud Edge introuvable.", code="melodi_sync_hub.node_not_found", http_status=404)
        node.status = clean_status
        node.updated_at = _utc_now()
        saved = await self.repo.save_node(node)
        await self._log_activity(
            "melodi_sync_hub.node.status_updated",
            saved.id,
            {"node_code": saved.node_code, "status": clean_status},
            actor_id,
        )
        return self.serialize_node(saved)

    async def delete_node(self, node_id: str, *, actor_id: Optional[str] = None) -> None:
        deleted = await self.repo.delete_node(node_id)
        if not deleted:
            raise MelodiBusinessError("Nœud Edge introuvable.", code="melodi_sync_hub.node_not_found", http_status=404)
        await self._log_activity("melodi_sync_hub.node.deleted", node_id, {}, actor_id)

    async def authenticate_token(self, raw_token: str) -> EdgeNodeModel:
        clean = str(raw_token or "").strip()
        if not clean:
            raise MelodiBusinessError("Jeton de nœud Edge manquant.", code="melodi_sync_hub.unauthorized", http_status=401)
        token_digest = hash_node_token(clean)
        node = await self.repo.get_node_by_token_hash(token_digest)
        if node is None or not hmac.compare_digest(node.token_hash, token_digest):
            raise MelodiBusinessError("Jeton de nœud Edge invalide.", code="melodi_sync_hub.unauthorized", http_status=401)
        if node.status != "active":
            raise MelodiBusinessError(
                f"Le nœud Edge '{node.node_code}' est '{node.status}'.",
                code="melodi_sync_hub.node_inactive",
                http_status=403,
            )
        return node

    async def record_heartbeat(self, node: EdgeNodeModel, app_version: str = "") -> dict[str, Any]:
        node.last_seen_at = _utc_now()
        if app_version:
            node.app_version = str(app_version).strip()[:64]
        node.updated_at = _utc_now()
        saved = await self.repo.save_node(node)
        return self.serialize_node(saved)

    async def _log_activity(
        self,
        summary_key: str,
        entity_id: str,
        params: dict[str, Any],
        actor_id: Optional[str],
    ) -> None:
        tracker = getattr(self.app, "activity_tracker", None)
        if not tracker:
            return
        try:
            await tracker.log(
                module="melodi_sync_hub",
                action=summary_key,
                entity_type="edge_node",
                entity_id=entity_id,
                actor_id=actor_id,
                summary_key=summary_key,
                summary_params=params,
            )
        except Exception as exc:
            err_tracker = getattr(self.app, "error_tracker", None)
            if err_tracker:
                await err_tracker.capture_exception(exc, code="melodi_sync_hub.activity_log_failed")
