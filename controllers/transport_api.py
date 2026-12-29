from __future__ import annotations

import gzip
import json
from typing import Any

from core.routing import Request, Response
from modules.melodi_sync_hub.services import BrokerService, NodeService


def _extract_bearer_token(request: Request) -> str:
    headers = getattr(request, "headers", None) or {}
    auth = headers.get("Authorization") or headers.get("authorization") or ""
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return str(headers.get("X-Melodi-Edge-Token") or headers.get("x-melodi-edge-token") or "").strip()


async def _parse_transport_body(request: Request) -> dict[str, Any]:
    headers = getattr(request, "headers", None) or {}
    encoding = str(headers.get("Content-Encoding") or headers.get("content-encoding") or "").lower()
    if "gzip" in encoding:
        raw_bytes = getattr(request, "body", None)
        if callable(raw_bytes):
            raw_bytes = await raw_bytes()
        if isinstance(raw_bytes, (bytes, bytearray)) and raw_bytes:
            return json.loads(gzip.decompress(raw_bytes).decode("utf-8"))
    body = request.json or {}
    return body if isinstance(body, dict) else {}


class SyncHubTransportController:
    """Endpoints machine-à-machine pour les instances MELODI Edge (auth par jeton de nœud)."""

    @staticmethod
    async def push(request: Request, response: Response):
        node = await NodeService(request.module).authenticate_token(_extract_bearer_token(request))
        body = await _parse_transport_body(request)
        events = body.get("events") if isinstance(body.get("events"), list) else []
        result = await BrokerService(request.module).ingest_push(node, events)
        return response.render_json({"success": True, "data": result})

    @staticmethod
    async def pull(request: Request, response: Response):
        node = await NodeService(request.module).authenticate_token(_extract_bearer_token(request))
        q = getattr(request, "query", None) or {}
        since_seq = int(q.get("since_seq_id", q.get("since", 0)) or 0)
        limit = int(q.get("limit", 100) or 100)
        raw_topics = str(q.get("topics") or "").strip()
        topics = [t.strip() for t in raw_topics.split(",") if t.strip()] if raw_topics else None
        result = await BrokerService(request.module).pull_downlink(
            node, since_seq_id=since_seq, limit=limit, topics=topics
        )
        return response.render_json({"success": True, "data": result})

    @staticmethod
    async def snapshot(request: Request, response: Response):
        node = await NodeService(request.module).authenticate_token(_extract_bearer_token(request))
        q = getattr(request, "query", None) or {}
        raw_topics = str(q.get("topics") or "").strip()
        topics = [t.strip() for t in raw_topics.split(",") if t.strip()] if raw_topics else None
        result = await BrokerService(request.module).build_snapshot(node, topics=topics)
        return response.render_json({"success": True, "data": result})

    @staticmethod
    async def heartbeat(request: Request, response: Response):
        node = await NodeService(request.module).authenticate_token(_extract_bearer_token(request))
        body = await _parse_transport_body(request)
        app_version = str(body.get("app_version") or "").strip()
        node_data = await NodeService(request.module).record_heartbeat(node, app_version=app_version)
        return response.render_json({"success": True, "data": node_data})
