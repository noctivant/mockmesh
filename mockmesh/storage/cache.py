"""
mockmesh.storage.cache
~~~~~~~~~~~~~~~~~~~~~~
File-based key-value store for cache-layer services (ElastiCache, Redis,
Memcached).  Lives in its own ``cache/`` directory inside the workspace so
cache metadata is visually separated from general NoSQL documents.

Workspace layout::

    .mockmesh/
    └── cache/
        ├── clusters.json          # ElastiCache cluster records
        ├── replication_groups.json
        └── …                      # any other cache-service collections

The file format and locking strategy are identical to NoSQLStorage so the
two backends can share code via :class:`~mockmesh.storage.nosql.NoSQLStorage`.
The only difference is the root directory (``cache/`` instead of ``nosql/``).
"""

from __future__ import annotations

from pathlib import Path

from mockmesh.storage.nosql import NoSQLStorage


class CacheStorage(NoSQLStorage):
    """JSON-file-based storage backend dedicated to caching services.

    Stored under ``<workspace>/cache/`` so cache metadata is clearly
    separated from the NoSQL document store used by DynamoDB / Cosmos DB.

    Args:
        root: ``.mockmesh/`` workspace root.
    """

    backend_type = "cache"

    def __init__(self, root: Path) -> None:
        # We intentionally bypass NoSQLStorage.__init__ so we can set
        # _store_dir to cache/ rather than nosql/.
        from mockmesh.storage.base import BaseStorage
        BaseStorage.__init__(self, root)
        self._store_dir = root / "cache"
        import threading
        self._locks: dict = {}
        self._global_lock = threading.Lock()
