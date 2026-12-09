from __future__ import annotations

import json
import os
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

from mockmesh.core.logger import get_logger
from mockmesh.storage.base import BaseStorage
from mockmesh.storage.utils import route_subdir, sanitize_name

_log = get_logger("storage.nosql")


_NOSQL_ROUTES: List[tuple] = [
    ("dynamodb", "aws"),
    ("sqs_", "aws"),
    ("s3_", "aws"),
    ("ssm_", "aws"),
    ("secretsmanager", "aws"),
    ("rds_", "aws"),
    ("kv_", "azure"),
    ("sb_", "azure"),
    ("azq_", "azure"),
    ("aztbl_", "azure"),
    ("eh_", "azure"),
    ("azappconfig", "azure"),
    ("cosmos--", "azure"),
    ("gcp_", "gcp"),
    ("fs_", "gcp"),
    ("pubsub_", "gcp"),
    ("mongo--", "mongodb"),
    ("redis_", "redis"),
    ("sql_table", "sql"),
    ("kafka_", "kafka"),
    ("rabbitmq_", "rabbitmq"),
]


class NoSQLStorage(BaseStorage):
    """Key/value collections stored as human-readable JSON files.

    ``<root>/nosql/<provider>/<collection>.json`` – one object per collection.

    * **Safe across threads and processes** – every read-modify-write holds a
      per-collection thread lock *and* an OS file lock (``.locks/``), and
      files are replaced atomically, so parallel test workers (pytest-xdist,
      multiprocessing) never lose writes.
    * **Fast reads** – a parsed collection is cached and only re-read when the
      file changes (another process wrote it); values handed out are copies.
    """

    backend_type = "nosql"
    _subdir = "nosql"

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self._store_dir = root / self._subdir
        self._locks: Dict[str, threading.Lock] = {}
        self._global_lock = threading.Lock()
        self._cache: Dict[str, Tuple[Tuple[int, int, int], Dict[str, Any]]] = {}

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

    def _route_subdir(self, collection: str) -> str:
        return route_subdir(collection, _NOSQL_ROUTES)

    def _collection_path(self, collection: str) -> Path:
        safe = sanitize_name(collection)
        subdir = self._route_subdir(collection)
        if subdir:
            target = self._store_dir / subdir
            target.mkdir(parents=True, exist_ok=True)
            return target / f"{safe}.json"
        return self._store_dir / f"{safe}.json"

    @contextmanager
    def _locked(self, collection: str) -> Iterator[None]:
        with self._global_lock:
            lock = self._locks.setdefault(collection, threading.Lock())
        with lock:
            lock_dir = self._store_dir / ".locks"
            lock_dir.mkdir(parents=True, exist_ok=True)
            with _file_lock(lock_dir / f"{sanitize_name(collection)}.lock"):
                yield

    def _load(self, collection: str) -> Dict[str, Any]:
        """The parsed collection (shared – never mutate it outside :meth:`_locked`)."""
        path = self._collection_path(collection)
        try:
            st = os.stat(path)
        except FileNotFoundError:
            self._cache.pop(collection, None)
            return {}
        signature = (st.st_ino, st.st_mtime_ns, st.st_size)
        cached = self._cache.get(collection)
        if cached is not None and cached[0] == signature:
            return cached[1]
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            data = {}
        if not isinstance(data, dict):
            data = {}
        self._cache[collection] = (signature, data)
        return data

    def _read(self, collection: str) -> Dict[str, Any]:  # kept for subclasses/compatibility
        return _clone(self._load(collection))

    def _write(self, collection: str, data: Dict[str, Any]) -> None:
        path = self._collection_path(collection)
        fd, tmp = tempfile.mkstemp(dir=str(path.parent), suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(json.dumps(data, indent=2, default=str))  # one-shot C encoder
            os.replace(tmp, str(path))
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        st = os.stat(path)
        self._cache[collection] = ((st.st_ino, st.st_mtime_ns, st.st_size), data)

    # ------------------------------------------------------------------
    # CRUD
    # ------------------------------------------------------------------

    def put(self, collection: str, key: str, value: Dict[str, Any]) -> None:
        value = _clone(value)
        with self._locked(collection):
            store = dict(self._load(collection))
            store[key] = value
            self._write(collection, store)
        _log.debug("NoSQL put", extra={"mm_collection": collection, "mm_key": key})

    def get(self, collection: str, key: str) -> Optional[Dict[str, Any]]:
        value = self._load(collection).get(key)
        return None if value is None else _clone(value)

    def delete(self, collection: str, key: str) -> bool:
        with self._locked(collection):
            store = self._load(collection)
            if key not in store:
                return False
            store = dict(store)
            del store[key]
            self._write(collection, store)
        return True

    def list(self, collection: str, prefix: str = "") -> List[Dict[str, Any]]:
        return [
            {"key": k, "value": _clone(v)}
            for k, v in self._load(collection).items()
            if not prefix or k.startswith(prefix)
        ]

    def find(self, collection: str, predicate: Callable[[Any], bool]) -> Optional[Tuple[str, Any]]:
        """First ``(key, value)`` whose value satisfies ``predicate`` – without copying the others."""
        for key, value in self._load(collection).items():
            if predicate(value):
                return key, _clone(value)
        return None

    def keys(self, collection: str) -> List[str]:
        return list(self._load(collection))

    def query(self, collection: str, **filters: Any) -> List[Dict[str, Any]]:
        return [
            {"key": k, "value": _clone(v)}
            for k, v in self._load(collection).items()
            if all(_matches_filter(v.get(f) if isinstance(v, dict) else None, pred) for f, pred in filters.items())
        ]

    # ------------------------------------------------------------------
    # Convenience helpers for interceptors
    # ------------------------------------------------------------------

    def list_collections(self) -> List[str]:
        return [p.stem for p in self._store_dir.rglob("*.json")]

    def drop(self, collection: str) -> bool:
        """Delete a whole collection."""
        path = self._collection_path(collection)
        with self._locked(collection):
            self._cache.pop(collection, None)
            if not path.exists():
                return False
            path.unlink()
        return True

    def clear(self) -> None:
        """Delete every collection."""
        import shutil

        with self._global_lock:
            self._cache.clear()
            if self._store_dir.exists():
                shutil.rmtree(self._store_dir, ignore_errors=True)
            self._store_dir.mkdir(parents=True, exist_ok=True)


def _clone(value: Any) -> Any:
    """Copy of JSON-shaped data (much faster than ``copy.deepcopy``)."""
    if isinstance(value, dict):
        return {k: _clone(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clone(v) for v in value]
    return value


@contextmanager
def _file_lock(path: Path) -> Iterator[None]:
    """Exclusive lock shared by every process using the same workspace."""
    with open(path, "a+b") as handle:
        if os.name == "nt":  # pragma: no cover – Windows
            import msvcrt

            while True:
                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
                    break
                except OSError:
                    continue
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _matches_filter(field_value: Any, predicate: Any) -> bool:
    if isinstance(predicate, dict):
        if "$gt" in predicate:
            return field_value is not None and field_value > predicate["$gt"]
        if "$lt" in predicate:
            return field_value is not None and field_value < predicate["$lt"]
        if "$in" in predicate:
            return field_value in predicate["$in"]
        return False
    return field_value == predicate
