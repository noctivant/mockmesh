"""
mockmesh.storage.nosql
~~~~~~~~~~~~~~~~~~~~~~
File-based NoSQL storage that mimics document stores such as DynamoDB and
Azure Cosmos DB.

Layout inside ``.mockmesh/``::

    .mockmesh/
    └── nosql/
        ├── <collection-1>.json        # one JSON file per collection
        ├── <collection-2>.json
        └── …

Each file is a JSON object keyed by document ID::

    {
      "doc-id-001": { … document … },
      "doc-id-002": { … document … }
    }

Design notes
------------
* Zero extra dependencies – uses ``json`` and ``pathlib`` only.
* Files are read-modify-write; a per-collection file lock prevents corruption
  under concurrent writes from the same process.
* The ``query()`` method supports equality and ``$gt`` / ``$lt`` operators
  using a lightweight filter DSL.
* ``atomic_write`` uses a temp-file + rename pattern to prevent partial writes.
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from mockmesh.core.logger import get_logger
from mockmesh.storage.base import BaseStorage

_log = get_logger("storage.nosql")


class NoSQLStorage(BaseStorage):
    """JSON-file-based document storage backend.

    Args:
        root: ``.mockmesh/`` workspace root.
    """

    backend_type = "nosql"

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self._store_dir = root / "nosql"
        self._locks: Dict[str, threading.Lock] = {}
        self._global_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        self._store_dir.mkdir(parents=True, exist_ok=True)
        self._ready = True
        _log.info("NoSQLStorage ready", extra={"mm_dir": str(self._store_dir)})

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _collection_path(self, collection: str) -> Path:
        safe = "".join(c if c.isalnum() or c in ("_", "-") else "_" for c in collection)
        return self._store_dir / f"{safe}.json"

    def _lock_for(self, collection: str) -> threading.Lock:
        with self._global_lock:
            if collection not in self._locks:
                self._locks[collection] = threading.Lock()
            return self._locks[collection]

    def _read(self, collection: str) -> Dict[str, Any]:
        path = self._collection_path(collection)
        if not path.exists():
            return {}
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return {}

    def _write(self, collection: str, data: Dict[str, Any]) -> None:
        path = self._collection_path(collection)
        # Atomic write: write to temp file then rename
        fd, tmp = tempfile.mkstemp(dir=str(self._store_dir), suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, default=str)
            os.replace(tmp, str(path))
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    # ------------------------------------------------------------------
    # CRUD
    # ------------------------------------------------------------------

    def put(self, collection: str, key: str, value: Dict[str, Any]) -> None:
        lock = self._lock_for(collection)
        with lock:
            store = self._read(collection)
            store[key] = value
            self._write(collection, store)
        _log.debug("NoSQL put", extra={"mm_collection": collection, "mm_key": key})

    def get(self, collection: str, key: str) -> Optional[Dict[str, Any]]:
        return self._read(collection).get(key)

    def delete(self, collection: str, key: str) -> bool:
        lock = self._lock_for(collection)
        with lock:
            store = self._read(collection)
            if key not in store:
                return False
            del store[key]
            self._write(collection, store)
        return True

    def list(self, collection: str, prefix: str = "") -> List[Dict[str, Any]]:
        store = self._read(collection)
        return [
            {"key": k, "value": v}
            for k, v in store.items()
            if not prefix or k.startswith(prefix)
        ]

    def query(self, collection: str, **filters: Any) -> List[Dict[str, Any]]:
        """Query documents using equality or ``$gt``/``$lt`` predicates.

        Usage::

            nosql.query("orders", status="pending")
            nosql.query("orders", amount={"$gt": 100})
        """
        all_records = self.list(collection)
        if not filters:
            return all_records

        result = []
        for record in all_records:
            v = record["value"]
            if all(_matches_filter(v.get(field), pred) for field, pred in filters.items()):
                result.append(record)
        return result

    # ------------------------------------------------------------------
    # Convenience helpers for interceptors
    # ------------------------------------------------------------------

    def list_collections(self) -> List[str]:
        """Return names of all collections currently persisted."""
        return [p.stem for p in self._store_dir.glob("*.json")]

    def drop_collection(self, collection: str) -> None:
        """Delete a collection file entirely."""
        path = self._collection_path(collection)
        if path.exists():
            path.unlink()
            _log.info("NoSQL collection dropped", extra={"mm_collection": collection})


def _matches_filter(field_value: Any, predicate: Any) -> bool:
    """Return True if *field_value* satisfies *predicate*.

    Supports:
    * Equality:  ``predicate`` is a scalar.
    * ``$gt``:   ``predicate`` is ``{"$gt": value}``.
    * ``$lt``:   ``predicate`` is ``{"$lt": value}``.
    * ``$in``:   ``predicate`` is ``{"$in": [val1, val2, …]}``.
    """
    if isinstance(predicate, dict):
        if "$gt" in predicate:
            return field_value is not None and field_value > predicate["$gt"]
        if "$lt" in predicate:
            return field_value is not None and field_value < predicate["$lt"]
        if "$in" in predicate:
            return field_value in predicate["$in"]
        return False
    return field_value == predicate
