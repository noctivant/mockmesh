"""
mockmesh.storage.sql
~~~~~~~~~~~~~~~~~~~~
SQLite-backed storage for MockMesh.

All data is written to ``<workspace>/.mockmesh/sql/mockmesh.db``.  Each
*collection* becomes a SQLite table with two columns:

.. code-block:: sql

    CREATE TABLE IF NOT EXISTS "<collection>" (
        key  TEXT PRIMARY KEY,
        data TEXT NOT NULL,           -- JSON blob
        updated_at TEXT NOT NULL      -- ISO-8601 timestamp
    );

This keeps the schema dead-simple while remaining flexible enough to store
any JSON-serialisable document.

Design notes
------------
* Uses ``sqlite3`` from the standard library – zero extra dependencies.
* Tables are auto-created on first ``put()`` so callers never worry about
  schema management.
* Thread-safety: a module-level ``threading.Lock`` serialises writes;
  reads use a separate connection per call.
* The ``query()`` method loads all rows and filters in Python rather than
  building dynamic SQL, which keeps the implementation simple and safe.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from mockmesh.core.logger import get_logger
from mockmesh.storage.base import BaseStorage

_log = get_logger("storage.sql")
_write_lock = threading.Lock()


def _now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


class SQLStorage(BaseStorage):
    """SQLite-based storage backend.

    Args:
        root: ``.mockmesh/`` workspace root.
    """

    backend_type = "sql"

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self._db_path = root / "sql" / "mockmesh.db"
        self._conn: Optional[sqlite3.Connection] = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self._db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._ready = True
        _log.info("SQLStorage ready", extra={"mm_db": str(self._db_path)})

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None
        self._ready = False

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

    def _ensure_table(self, collection: str) -> None:
        """Create the table for *collection* if it doesn't exist."""
        sql = f"""
            CREATE TABLE IF NOT EXISTS "{_sanitize(collection)}" (
                key        TEXT PRIMARY KEY,
                data       TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """
        with _write_lock:
            self._conn.execute(sql)
            self._conn.commit()

    # ------------------------------------------------------------------
    # CRUD
    # ------------------------------------------------------------------

    def put(self, collection: str, key: str, value: Dict[str, Any]) -> None:
        self._ensure_table(collection)
        sql = f"""
            INSERT INTO "{_sanitize(collection)}" (key, data, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET data=excluded.data, updated_at=excluded.updated_at
        """
        with _write_lock:
            self._conn.execute(sql, (key, json.dumps(value), _now()))
            self._conn.commit()
        _log.debug("SQL put", extra={"mm_collection": collection, "mm_key": key})

    def get(self, collection: str, key: str) -> Optional[Dict[str, Any]]:
        self._ensure_table(collection)
        cur = self._conn.execute(
            f'SELECT data FROM "{_sanitize(collection)}" WHERE key = ?', (key,)
        )
        row = cur.fetchone()
        if row is None:
            return None
        return json.loads(row["data"])

    def delete(self, collection: str, key: str) -> bool:
        self._ensure_table(collection)
        with _write_lock:
            cur = self._conn.execute(
                f'DELETE FROM "{_sanitize(collection)}" WHERE key = ?', (key,)
            )
            self._conn.commit()
        return cur.rowcount > 0

    def list(self, collection: str, prefix: str = "") -> List[Dict[str, Any]]:
        self._ensure_table(collection)
        if prefix:
            cur = self._conn.execute(
                f'SELECT key, data FROM "{_sanitize(collection)}" WHERE key LIKE ?',
                (f"{prefix}%",),
            )
        else:
            cur = self._conn.execute(
                f'SELECT key, data FROM "{_sanitize(collection)}"'
            )
        return [{"key": row["key"], "value": json.loads(row["data"])} for row in cur.fetchall()]

    def query(self, collection: str, **filters: Any) -> List[Dict[str, Any]]:
        all_records = self.list(collection)
        if not filters:
            return all_records
        result = []
        for record in all_records:
            v = record["value"]
            if all(v.get(k) == val for k, val in filters.items()):
                result.append(record)
        return result

    # ------------------------------------------------------------------
    # Convenience helpers for interceptors
    # ------------------------------------------------------------------

    def execute_raw(self, sql: str, params: tuple = ()) -> List[dict]:
        """Execute arbitrary SQL and return rows as dicts.

        Useful for interceptors that need to simulate ``SELECT`` queries.

        Args:
            sql:    SQL statement.
            params: Positional parameters.

        Returns:
            List of row dicts.
        """
        cur = self._conn.execute(sql, params)
        if cur.description is None:
            return []
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def _sanitize(name: str) -> str:
    """Strip characters that are dangerous in SQL identifiers."""
    return "".join(c for c in name if c.isalnum() or c in ("_", "-"))
