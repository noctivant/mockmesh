from __future__ import annotations

from mockmesh.storage.nosql import NoSQLStorage
from mockmesh.storage.utils import route_subdir

_CACHE_ROUTES: list = [
    ("clusters", "aws"),
    ("replication_groups", "aws"),
    ("redis_", "redis"),
]


class CacheStorage(NoSQLStorage):
    """ElastiCache / Redis data in ``<workspace>/cache/`` (same guarantees as :class:`NoSQLStorage`)."""

    backend_type = "cache"
    _subdir = "cache"

    @staticmethod
    def _route_subdir(collection: str) -> str:  # type: ignore[override]
        return route_subdir(collection, _CACHE_ROUTES)
