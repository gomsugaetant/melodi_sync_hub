from __future__ import annotations

from core.routing import Request, Response, require_permission, cache_response, invalidate_cache
from modules.melodi_sync_hub.config import MelodiSyncHubConfig
from modules.melodi_sync_hub.services import BrokerService, NodeService


def _actor_id(request: Request) -> str | None:
    user = getattr(request, "user", None)
    if isinstance(user, dict):
        return str(user.get("id") or "") or None
    return str(getattr(user, "id", "") or "") or None


class SyncHubAdminAPIController:
    """Contrôleur REST d'administration de MELODI Sync Hub (RBAC + pagination serveur)."""

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:read")
    @cache_response(ttl=15, scope="user", tags=[MelodiSyncHubConfig.CACHE_TAG_STATS])
    async def stats(request: Request, response: Response):
        data = await BrokerService(request.module).get_stats()
        return response.render_json({"success": True, "data": data})

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:read")
    @cache_response(ttl=30, scope="user", tags=[MelodiSyncHubConfig.CACHE_TAG_NODES])
    async def list_nodes(request: Request, response: Response):
        q = getattr(request, "query", None) or {}
        limit = min(MelodiSyncHubConfig.MAX_LIMIT, max(1, int(q.get("limit", MelodiSyncHubConfig.DEFAULT_LIMIT) or 50)))
        offset = max(0, int(q.get("offset", 0) or 0))
        data = await NodeService(request.module).list_nodes(
            query=q.get("q"),
            status=q.get("status"),
            limit=limit,
            offset=offset,
        )
        return response.render_json({"success": True, **data})

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:write")
    @invalidate_cache(tags=[MelodiSyncHubConfig.CACHE_TAG_NODES, MelodiSyncHubConfig.CACHE_TAG_STATS])
    async def create_node(request: Request, response: Response):
        body = request.json or request.form or {}
        node = await NodeService(request.module).create_node(body, actor_id=_actor_id(request))
        return response.render_json({"success": True, "data": node}, status_code=201)

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:write")
    @invalidate_cache(tags=[MelodiSyncHubConfig.CACHE_TAG_NODES])
    async def rotate_token(request: Request, response: Response):
        node_id = (request.params or {}).get("node_id", "")
        node = await NodeService(request.module).rotate_token(node_id, actor_id=_actor_id(request))
        return response.render_json({"success": True, "data": node})

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:write")
    @invalidate_cache(tags=[MelodiSyncHubConfig.CACHE_TAG_NODES, MelodiSyncHubConfig.CACHE_TAG_STATS])
    async def update_node_status(request: Request, response: Response):
        node_id = (request.params or {}).get("node_id", "")
        body = request.json or request.form or {}
        node = await NodeService(request.module).update_status(
            node_id, str(body.get("status") or ""), actor_id=_actor_id(request)
        )
        return response.render_json({"success": True, "data": node})

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:write")
    @invalidate_cache(tags=[MelodiSyncHubConfig.CACHE_TAG_NODES, MelodiSyncHubConfig.CACHE_TAG_STATS])
    async def delete_node(request: Request, response: Response):
        node_id = (request.params or {}).get("node_id", "")
        await NodeService(request.module).delete_node(node_id, actor_id=_actor_id(request))
        return response.render_json({"success": True})

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:read")
    async def list_events(request: Request, response: Response):
        q = getattr(request, "query", None) or {}
        limit = min(MelodiSyncHubConfig.MAX_LIMIT, max(1, int(q.get("limit", MelodiSyncHubConfig.DEFAULT_LIMIT) or 50)))
        offset = max(0, int(q.get("offset", 0) or 0))
        data = await BrokerService(request.module).list_events(
            topic=q.get("topic") or None,
            direction=q.get("direction") or None,
            node_id=q.get("node_id") or None,
            limit=limit,
            offset=offset,
        )
        return response.render_json({"success": True, **data})

    @staticmethod
    @require_permission("melodi_sync_hub.nodes:read")
    async def list_dlq(request: Request, response: Response):
        q = getattr(request, "query", None) or {}
        limit = min(MelodiSyncHubConfig.MAX_LIMIT, max(1, int(q.get("limit", MelodiSyncHubConfig.DEFAULT_LIMIT) or 50)))
        offset = max(0, int(q.get("offset", 0) or 0))
        data = await BrokerService(request.module).list_dlq(
            status=q.get("status") or None,
            node_id=q.get("node_id") or None,
            limit=limit,
            offset=offset,
        )
        return response.render_json({"success": True, **data})

    @staticmethod
    @require_permission("melodi_sync_hub.dlq:write")
    @invalidate_cache(tags=[MelodiSyncHubConfig.CACHE_TAG_STATS])
    async def retry_dlq(request: Request, response: Response):
        dlq_id = (request.params or {}).get("dlq_id", "")
        entry = await BrokerService(request.module).retry_dlq(dlq_id)
        return response.render_json({"success": True, "data": entry})

    @staticmethod
    @require_permission("melodi_sync_hub.dlq:write")
    @invalidate_cache(tags=[MelodiSyncHubConfig.CACHE_TAG_STATS])
    async def resolve_dlq(request: Request, response: Response):
        dlq_id = (request.params or {}).get("dlq_id", "")
        entry = await BrokerService(request.module).resolve_dlq(dlq_id)
        return response.render_json({"success": True, "data": entry})
