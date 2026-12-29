from __future__ import annotations

from core import get_prefix_table
from core.db.base_module_tables import BaseModuleTables

MODULE_NAME = "melodi_sync_hub"
MODULE_TITLE = "MELODI Sync Hub"
PREFIX_TABLE = get_prefix_table(MODULE_NAME)


class MelodiSyncHubTables(BaseModuleTables):
    """Tables SQL dynamiquement préfixées pour melodi_sync_hub."""

    NODES = f"{PREFIX_TABLE}nodes"
    EVENTS = f"{PREFIX_TABLE}events"
    CURSORS = f"{PREFIX_TABLE}cursors"
    DLQ = f"{PREFIX_TABLE}dlq"


class MelodiSyncHubConfig:
    DEFAULT_LIMIT = 50
    MAX_LIMIT = 200
    DEFAULT_PULL_LIMIT = 100
    MAX_PULL_LIMIT = 500
    ONLINE_THRESHOLD_SECONDS = 300
    CACHE_TAG_NODES = f"{MODULE_NAME}.nodes"
    CACHE_TAG_STATS = f"{MODULE_NAME}.stats"
