from __future__ import annotations

from typing import Any, Optional

from core.module import ApplicationModule, Perm
from modules.melodi_sync_hub.controllers import (
    MelodiSyncHubWebController,
    SyncHubAdminAPIController,
    SyncHubTransportController,
)
from modules.melodi_sync_hub.services import BrokerService, HubTopicRegistry


class MelodiSyncHubModule(ApplicationModule):
    """Module central MELODI Sync Hub : broker d'événements multi-boutiques pour MELODI Edge."""

    def __init__(self) -> None:
        super().__init__(name="melodi_sync_hub", router_name="melodi_sync_hub")
        self.topic_registry = HubTopicRegistry()

    permissions = [
        Perm("nodes:read", description="Consulter les boutiques Edge, événements et DLQ"),
        Perm("nodes:write", description="Créer, suspendre, révoquer et gérer les boutiques Edge"),
        Perm("dlq:write", description="Rejouer ou résoudre les erreurs de synchronisation (DLQ)"),
    ]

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
        """Facade publique pour les modules centraux (via integration_with_module)."""
        return await BrokerService(self).publish_downlink(
            topic=topic,
            entity_type=entity_type,
            entity_id=entity_id,
            payload=payload,
            target_node_id=target_node_id,
            event_id=event_id,
            idempotency_key=idempotency_key,
        )

    async def run_dev_migrations(self) -> None:
        from modules.melodi_sync_hub.models import (
            EdgeNodeModel,
            SyncCursorModel,
            SyncDlqModel,
            SyncEventModel,
        )

        await self.app.db.create_all([EdgeNodeModel, SyncEventModel, SyncCursorModel, SyncDlqModel])

    def _register_routes(self) -> None:
        # Transport Edge machine-à-machine (auth par jeton de nœud)
        self.api_router.add_route("/transport/push", SyncHubTransportController.push, methods=["POST"])
        self.api_router.add_route("/transport/pull", SyncHubTransportController.pull, methods=["GET"])
        self.api_router.add_route("/transport/snapshot", SyncHubTransportController.snapshot, methods=["GET"])
        self.api_router.add_route("/transport/heartbeat", SyncHubTransportController.heartbeat, methods=["POST"])

        # Administration SPA (RBAC)
        for router in (self.api_router, self.api_admin_router):
            router.add_route("/stats", SyncHubAdminAPIController.stats, methods=["GET"])
            router.add_route("/nodes", SyncHubAdminAPIController.list_nodes, methods=["GET"])
            router.add_route("/nodes", SyncHubAdminAPIController.create_node, methods=["POST"])
            router.add_route("/nodes/<node_id>/rotate-token", SyncHubAdminAPIController.rotate_token, methods=["POST"])
            router.add_route("/nodes/<node_id>/status", SyncHubAdminAPIController.update_node_status, methods=["PUT"])
            router.add_route("/nodes/<node_id>", SyncHubAdminAPIController.delete_node, methods=["DELETE"])
            router.add_route("/events", SyncHubAdminAPIController.list_events, methods=["GET"])
            router.add_route("/dlq", SyncHubAdminAPIController.list_dlq, methods=["GET"])
            router.add_route("/dlq/<dlq_id>/retry", SyncHubAdminAPIController.retry_dlq, methods=["POST"])
            router.add_route("/dlq/<dlq_id>/resolve", SyncHubAdminAPIController.resolve_dlq, methods=["POST"])

        self.admin_router.add_route("", MelodiSyncHubWebController.index, methods=["GET"])
        self.admin_router.add_route("/", MelodiSyncHubWebController.index, methods=["GET"])

    def _register_navigation(self) -> None:
        perm_read = "melodi_sync_hub.nodes:read"
        self.register_navigation(
            id="melodi_sync_hub_root",
            label="Sync Hub (Edge)",
            icon="name=hub&fill=white",
            url="/admin/melodi_sync_hub/#/nodes",
            priority=55,
            required_permission=perm_read,
            children=[
                {
                    "id": "melodi_sync_hub_nodes",
                    "label": "Boutiques Edge",
                    "icon": "name=storefront&fill=white",
                    "url": "/admin/melodi_sync_hub/#/nodes",
                    "required_permission": perm_read,
                },
                {
                    "id": "melodi_sync_hub_events",
                    "label": "Journal d'événements",
                    "icon": "name=sync&fill=white",
                    "url": "/admin/melodi_sync_hub/#/events",
                    "required_permission": perm_read,
                },
                {
                    "id": "melodi_sync_hub_dlq",
                    "label": "File d'erreurs (DLQ)",
                    "icon": "name=report_problem&fill=white",
                    "url": "/admin/melodi_sync_hub/#/dlq",
                    "required_permission": perm_read,
                },
            ],
        )

    async def _register_branch_vfk(self, _branches_module) -> None:
        from modules.melodi_sync_hub.config import MelodiSyncHubTables
        from modules.melodi_sync_hub.repositories import SyncHubRepository

        if hasattr(self, "register_virtual_fk"):
            self.register_virtual_fk(
                source_table=MelodiSyncHubTables.NODES,
                source_column="branch_id",
                target_module="melodi_branches",
                target_table="branches",
                on_delete="SET_NULL",
            )

        async def _on_branch_before_delete(payload: dict[str, Any]) -> dict[str, Any]:
            branch_id = str(payload.get("id") or payload.get("branch_id") or "").strip()
            if branch_id:
                await SyncHubRepository(self).clear_branch_reference(branch_id)
            return payload

        if hasattr(self.app, "hooks") and hasattr(self.app.hooks, "add_filter"):
            self.app.hooks.add_filter("melodi_branches.before_delete", _on_branch_before_delete)

    async def load(self) -> None:
        await self.run_dev_migrations()
        self._register_routes()
        self._register_navigation()
        if hasattr(self, "integration_with_module"):
            await self.integration_with_module("melodi_branches", self._register_branch_vfk)


module = MelodiSyncHubModule()
