from __future__ import annotations

import inspect
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional

UplinkHandler = Callable[[dict[str, Any]], Awaitable[None] | None]
SnapshotProvider = Callable[[dict[str, Any]], Awaitable[list[dict[str, Any]]] | list[dict[str, Any]]]


@dataclass
class TopicRegistration:
    topic: str
    handler: UplinkHandler
    conflict_strategy: str = "central_wins"
    owner_module: str = ""


class HubTopicRegistry:
    """Registre déclaratif des topics et fournisseurs de snapshots exposés aux modules centraux.

    Usage depuis un module métier central via ``integration_with_module("melodi_sync_hub", ...)`` :
        hub_module.topic_registry.register_uplink_handler("pos.sale.created", on_sale_created)
        hub_module.topic_registry.register_snapshot_provider("catalog.products", provide_products)
    """

    def __init__(self) -> None:
        self._uplink_handlers: Dict[str, List[TopicRegistration]] = {}
        self._snapshot_providers: Dict[str, SnapshotProvider] = {}

    def register_uplink_handler(
        self,
        topic: str,
        handler: UplinkHandler,
        *,
        conflict_strategy: str = "central_wins",
        owner_module: str = "",
    ) -> None:
        clean_topic = str(topic or "").strip()
        if not clean_topic:
            raise ValueError("Le nom du topic ne peut pas être vide.")
        self._uplink_handlers.setdefault(clean_topic, []).append(
            TopicRegistration(
                topic=clean_topic,
                handler=handler,
                conflict_strategy=conflict_strategy,
                owner_module=owner_module,
            )
        )

    def register_snapshot_provider(self, topic: str, provider: SnapshotProvider) -> None:
        clean_topic = str(topic or "").strip()
        if not clean_topic:
            raise ValueError("Le nom du topic snapshot ne peut pas être vide.")
        self._snapshot_providers[clean_topic] = provider

    def get_uplink_handlers(self, topic: str) -> List[TopicRegistration]:
        return list(self._uplink_handlers.get(topic, []))

    def get_snapshot_provider(self, topic: str) -> Optional[SnapshotProvider]:
        return self._snapshot_providers.get(topic)

    def list_registered_topics(self) -> dict[str, list[str]]:
        return {
            "uplink": sorted(self._uplink_handlers.keys()),
            "snapshot": sorted(self._snapshot_providers.keys()),
        }

    async def dispatch_uplink(self, topic: str, envelope: dict[str, Any]) -> int:
        handlers = self.get_uplink_handlers(topic)
        called = 0
        for reg in handlers:
            res = reg.handler(envelope)
            if inspect.isawaitable(res):
                await res
            called += 1
        return called

    async def collect_snapshot(self, topic: str, context: dict[str, Any]) -> list[dict[str, Any]]:
        provider = self.get_snapshot_provider(topic)
        if provider is None:
            return []
        res = provider(context)
        if inspect.isawaitable(res):
            res = await res
        return list(res) if isinstance(res, list) else []
