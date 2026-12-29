from __future__ import annotations

import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from core.error_tracking import MelodiBusinessError
from modules.melodi_sync_hub.models import (
    EdgeNodeModel,
    SyncCursorModel,
    SyncDlqModel,
    SyncEventModel,
)
from modules.melodi_sync_hub.services import BrokerService, HubTopicRegistry, NodeService


class _FakeDB:
    def __init__(self, engine):
        self._sm = async_sessionmaker(engine, expire_on_commit=False)

    @asynccontextmanager
    async def get_session(self, read_only: bool = False):
        async with self._sm() as session:
            yield session

    def get_read_session(self):
        return self.get_session(read_only=True)


class TestMelodiSyncHub(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with self.engine.begin() as conn:
            for model in (EdgeNodeModel, SyncEventModel, SyncCursorModel, SyncDlqModel):
                await conn.run_sync(model.__table__.create)
        self.registry = HubTopicRegistry()
        self.app = SimpleNamespace(db=_FakeDB(self.engine), event_bus=None, error_tracker=None, activity_tracker=None)
        self.mod = SimpleNamespace(name="melodi_sync_hub", app=self.app, topic_registry=self.registry)
        self.node_svc = NodeService(self.mod)
        self.broker = BrokerService(self.mod, registry=self.registry)

    async def asyncTearDown(self):
        await self.engine.dispose()

    async def test_node_provisioning_auth_and_suspension(self):
        created = await self.node_svc.create_node({"node_code": "BTQ-01", "name": "Boutique Centre"})
        self.assertEqual(created["node_code"], "BTQ-01")
        token = created["api_token"]
        self.assertTrue(token.startswith("mledge_"))

        auth_node = await self.node_svc.authenticate_token(token)
        self.assertEqual(auth_node.id, created["id"])

        await self.node_svc.update_status(created["id"], "suspended")
        with self.assertRaises(MelodiBusinessError):
            await self.node_svc.authenticate_token(token)

        await self.node_svc.update_status(created["id"], "active")
        rotated = await self.node_svc.rotate_token(created["id"])
        with self.assertRaises(MelodiBusinessError):
            await self.node_svc.authenticate_token(token)
        self.assertEqual((await self.node_svc.authenticate_token(rotated["api_token"])).id, created["id"])

    async def test_push_idempotency_and_causal_ordering(self):
        created = await self.node_svc.create_node({"node_code": "BTQ-02", "name": "Boutique Nord"})
        node = await self.node_svc.authenticate_token(created["api_token"])

        received_order: list[str] = []

        async def on_sale(envelope: dict):
            received_order.append(envelope["entity_id"])

        self.registry.register_uplink_handler("pos.sale.created", on_sale)

        # Envoi dans le désordre : local_seq 2 avant local_seq 1
        res1 = await self.broker.ingest_push(
            node,
            [
                {"local_seq": 2, "event_id": "ev-2", "topic": "pos.sale.created", "entity_type": "sale", "entity_id": "SALE-2", "payload": {"total": 200}},
                {"local_seq": 1, "event_id": "ev-1", "topic": "pos.sale.created", "entity_type": "sale", "entity_id": "SALE-1", "payload": {"total": 100}},
            ],
        )
        self.assertEqual(res1["accepted_ids"], ["ev-1", "ev-2"])
        self.assertEqual(received_order, ["SALE-1", "SALE-2"])

        # Double push idempotent
        res2 = await self.broker.ingest_push(
            node,
            [
                {"local_seq": 1, "event_id": "ev-1", "topic": "pos.sale.created", "entity_type": "sale", "entity_id": "SALE-1", "payload": {"total": 100}},
            ],
        )
        self.assertEqual(res2["accepted_ids"], [])
        self.assertEqual(res2["duplicate_ids"], ["ev-1"])
        self.assertEqual(received_order, ["SALE-1", "SALE-2"])

    async def test_dlq_isolation_and_retry(self):
        created = await self.node_svc.create_node({"node_code": "BTQ-03", "name": "Boutique Sud"})
        node = await self.node_svc.authenticate_token(created["api_token"])

        should_fail = {"value": True}
        applied: list[str] = []

        async def flaky_handler(envelope: dict):
            if should_fail["value"]:
                raise RuntimeError("Stock insuffisant temporaire")
            applied.append(envelope["event_id"])

        self.registry.register_uplink_handler("stock.move", flaky_handler)

        res = await self.broker.ingest_push(
            node,
            [{"local_seq": 1, "event_id": "ev-dlq-1", "topic": "stock.move", "entity_type": "move", "entity_id": "MV-1", "payload": {"delta": -2}}],
        )
        self.assertEqual(res["failed_ids"], ["ev-dlq-1"])

        dlq_list = await self.broker.list_dlq(status="open")
        self.assertEqual(dlq_list["total"], 1)
        dlq_id = dlq_list["items"][0]["id"]

        # Correction puis rejeu DLQ
        should_fail["value"] = False
        retried = await self.broker.retry_dlq(dlq_id)
        self.assertEqual(retried["status"], "resolved")
        self.assertEqual(retried["attempts"], 2)
        self.assertEqual(applied, ["ev-dlq-1"])

    async def test_downlink_broadcast_vs_targeted_and_snapshot(self):
        n1 = await self.node_svc.create_node({"node_code": "BTQ-A", "name": "Boutique A"})
        n2 = await self.node_svc.create_node({"node_code": "BTQ-B", "name": "Boutique B"})
        node_a = await self.node_svc.authenticate_token(n1["api_token"])
        node_b = await self.node_svc.authenticate_token(n2["api_token"])

        await self.broker.publish_downlink(
            topic="catalog.product.updated",
            entity_type="product",
            entity_id="PROD-1",
            payload={"price": 1500},
        )
        await self.broker.publish_downlink(
            topic="promo.local",
            entity_type="promo",
            entity_id="PROMO-A",
            payload={"discount": 10},
            target_node_id=node_a.id,
        )

        pull_a = await self.broker.pull_downlink(node_a, since_seq_id=0)
        pull_b = await self.broker.pull_downlink(node_b, since_seq_id=0)
        self.assertEqual(len(pull_a["events"]), 2)
        self.assertEqual(len(pull_b["events"]), 1)
        self.assertEqual(pull_b["events"][0]["entity_id"], "PROD-1")

        async def provide_products(_ctx: dict):
            return [{"id": "PROD-1", "price": 1500}]

        self.registry.register_snapshot_provider("catalog.products", provide_products)
        snap = await self.broker.build_snapshot(node_b, topics=["catalog.products"])
        self.assertGreaterEqual(snap["snapshot_seq_id"], 2)
        self.assertEqual(len(snap["topics"]["catalog.products"]), 1)


if __name__ == "__main__":
    unittest.main()
