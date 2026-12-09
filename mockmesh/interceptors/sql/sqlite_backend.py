"""Run intercepted SQL on SQLite.

Each mocked database (``psycopg2.connect(dbname="shop")`` → ``shop``) is a
SQLite file in the workspace (``sql/databases/<name>.sqlite3``), so real SQL
works: expressions, joins, aggregates, ``GROUP BY``, sub-queries,
``RETURNING``, constraints …

Postgres/MySQL specifics are translated on the way in:

* parameter styles ``%s``, ``%(name)s``, ``$1`` (``?`` and ``:name`` pass through);
* ``SERIAL``/``AUTO_INCREMENT``/``GENERATED … AS IDENTITY`` → SQLite rowid keys;
* ``NOW()``, ``gen_random_uuid()``, ``version()``, ``current_database()`` …;
* ``ILIKE``, ``::type`` casts, ``public.`` prefixes, MySQL table options,
  ``TRUNCATE``, ``INSERT IGNORE``;
* session statements (``BEGIN``, ``SET``, ``USE``, ``CREATE EXTENSION`` …) are no-ops.

Statements SQLite still cannot run are logged and answered with an empty
result (or raised with ``fallback_mode="error"``); constraint violations
raise the driver's own ``IntegrityError``.
"""
from __future__ import annotations

import datetime
import decimal
import importlib
import json
import re
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.sql.common import MockQueryResult, get_operation_defaults

_log = get_logger("interceptors.sql.sqlite")

_BOOL_TYPE = "MMBOOL"
sqlite3.register_converter(_BOOL_TYPE, lambda raw: raw.strip().lower() not in (b"0", b"f", b"false", b"n", b"no", b"off", b""))

_NOOP_PREFIXES = (
    "BEGIN", "START TRANSACTION", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE", "SET ", "USE ",
    "SHOW ", "CREATE EXTENSION", "CREATE SCHEMA", "CREATE DATABASE", "CREATE ROLE", "CREATE USER",
    "DROP EXTENSION", "DROP SCHEMA", "DROP DATABASE", "DROP ROLE", "DROP USER", "GRANT", "REVOKE",
    "LOCK", "UNLOCK", "ANALYZE", "VACUUM", "COMMENT ON", "LISTEN", "UNLISTEN", "NOTIFY", "DISCARD",
    "DEALLOCATE", "FLUSH", "RESET ",
)


# ---------------------------------------------------------------------------
# Translation
# ---------------------------------------------------------------------------

def translate(sql: str, params: Any = None) -> Tuple[str, Union[tuple, dict]]:
    """Postgres/MySQL flavoured SQL + DB-API params → SQLite SQL + params."""
    text = _rewrite_placeholders(sql, has_params=params is not None)
    text = _rewrite_dialect(text)
    return text, _adapt_params(params)


def _rewrite_placeholders(sql: str, has_params: bool) -> str:
    out: List[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch in ("'", '"', "`"):  # quoted literal / identifier
            j = i + 1
            while j < n:
                if sql[j] == ch:
                    if j + 1 < n and sql[j + 1] == ch:  # doubled quote escape
                        j += 2
                        continue
                    break
                j += 1
            out.append(sql[i:j + 1])
            i = j + 1
            continue
        if sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j == -1 else j
            out.append(sql[i:j])
            i = j
            continue
        if sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            j = n if j == -1 else j + 2
            out.append(sql[i:j])
            i = j
            continue
        if ch == "%" and has_params:
            if sql.startswith("%%", i):
                out.append("%")
                i += 2
                continue
            if sql.startswith("%s", i):
                out.append("?")
                i += 2
                continue
            m = re.match(r"%\((\w+)\)s", sql[i:])
            if m:
                out.append(f":{m.group(1)}")
                i += m.end()
                continue
        if ch == "$":
            m = re.match(r"\$(\d+)", sql[i:])
            if m:
                out.append(f"?{m.group(1)}")
                i += m.end()
                continue
        if sql.startswith("::", i):  # Postgres cast: value::type → value
            m = re.match(r"::\s*[A-Za-z_][\w ]*?(?:\(\s*\d+(?:\s*,\s*\d+)?\s*\))?(?:\[\])?(?=[\s,);]|$)", sql[i:])
            if m:
                i += m.end()
                continue
        out.append(ch)
        i += 1
    return "".join(out)


_DDL_RULES: List[Tuple[str, str]] = [
    (r"\b(?:BIG|SMALL)?SERIAL\b", "INTEGER"),
    (r"\b(?:TINY|SMALL|MEDIUM|BIG)?INT(?:EGER)?(?:\s*\(\s*\d+\s*\))?(?:\s+UNSIGNED)?"
     r"(?=(?:\s+NOT\s+NULL)?\s+AUTO_INCREMENT\b)", "INTEGER"),
    (r"\bAUTO_INCREMENT\b(?!\s*=)", ""),
    (r"\b(?:BIG|SMALL)?INT(?:EGER)?\s+GENERATED\s+(?:ALWAYS|BY\s+DEFAULT)\s+AS\s+IDENTITY(?:\s*\([^)]*\))?", "INTEGER"),
    (r"\bBOOL(?:EAN)?\b", _BOOL_TYPE),
    (r"\bTINYINT\s*\(\s*1\s*\)", _BOOL_TYPE),
    (r"\bENUM\s*\([^)]*\)", "TEXT"),
    (r"\b(\w+)\s*\[\]", r"\1"),
    (r"\bUNSIGNED\b", ""),
    (r"\bON\s+UPDATE\s+CURRENT_TIMESTAMP(?:\(\))?", ""),
    (r"\b(?:CHARACTER\s+SET|CHARSET)\s+\w+", ""),
    (r"\bCOMMENT\s+'(?:[^']|'')*'", ""),
    (r"\bDEFAULT\s+([A-Za-z_]\w*\(\s*\))", r"DEFAULT (\1)"),
    (r"\)\s*(?:(?:ENGINE|DEFAULT\s+CHARSET|CHARSET|COLLATE|AUTO_INCREMENT|ROW_FORMAT|COMMENT)\s*=?\s*\S+\s*)+;?\s*$", ")"),
]

_DML_RULES: List[Tuple[str, str]] = [
    (r"\bILIKE\b", "LIKE"),
    (r"\bpublic\.", ""),
    (r"^\s*INSERT\s+IGNORE\b", "INSERT OR IGNORE"),
    (r"\b(DROP\s+TABLE\b[^;]*?)\s+(?:CASCADE|RESTRICT)\b", r"\1"),
]


def _rewrite_dialect(sql: str) -> str:
    verb = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
    if verb in ("CREATE", "ALTER"):
        for pattern, repl in _DDL_RULES:
            sql = re.sub(pattern, repl, sql, flags=re.IGNORECASE)
    for pattern, repl in _DML_RULES:
        sql = re.sub(pattern, repl, sql, flags=re.IGNORECASE)
    return sql


def _adapt_value(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, str, bytes)):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat(sep=" ") if isinstance(value, datetime.datetime) else value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, default=str)
    return str(value)


def _adapt_params(params: Any) -> Union[tuple, dict]:
    if params is None:
        return ()
    if isinstance(params, dict):
        return {k: _adapt_value(v) for k, v in params.items()}
    if isinstance(params, (list, tuple)):
        return tuple(_adapt_value(v) for v in params)
    return (_adapt_value(params),)


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

class SQLiteDatabase:
    """One mocked database: a SQLite connection shared by every mock connection to it."""

    def __init__(self, name: str, path: Optional[Path], engine_version: str = "16.1") -> None:
        self.name = name
        self.path = path
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(path) if path else ":memory:", check_same_thread=False, timeout=30,
                                     isolation_level=None, detect_types=sqlite3.PARSE_DECLTYPES)
        self.lock = threading.RLock()
        self._tx_owner: Optional[object] = None  # token of the mock connection whose transaction is open
        functions: Dict[str, Tuple[int, Callable[..., Any]]] = {
            "now": (0, lambda: datetime.datetime.now().isoformat(sep=" ", timespec="seconds")),
            "gen_random_uuid": (0, lambda: str(uuid.uuid4())),
            "uuid_generate_v4": (0, lambda: str(uuid.uuid4())),
            "uuid": (0, lambda: str(uuid.uuid4())),
            "version": (0, lambda: f"{engine_version} (MockMesh)"),
            "current_database": (0, lambda: name),
            "database": (0, lambda: name),
        }
        for fname, (nargs, fn) in functions.items():
            self._conn.create_function(fname, nargs, fn)

    def run(self, sql: str, params: Union[tuple, dict]) -> MockQueryResult:
        with self.lock:
            cur = self._conn.execute(sql, params)
            if cur.description:
                rows = [tuple(r) for r in cur.fetchall()]
                return MockQueryResult(rows, description=[(d[0], None, None, None, None, None, None)
                                                          for d in cur.description],
                                       rowcount=len(rows), lastrowid=cur.lastrowid)
            return MockQueryResult([], rowcount=cur.rowcount, lastrowid=cur.lastrowid)

    # -- transactions ---------------------------------------------------------
    #
    # Every mock connection to this database shares one SQLite connection, so
    # one transaction can be open at a time; it belongs to the mock connection
    # that started it. A write from *another* mock connection commits it first,
    # which keeps writes visible across connections, as before transactions
    # existed. ``rollback()`` therefore undoes the connection's own uncommitted
    # writes unless another connection wrote in between.

    def begin(self, owner: object) -> None:
        with self.lock:
            if self._tx_owner is owner:
                return
            self._end_foreign(owner)
            if not self._conn.in_transaction:
                self._conn.execute("BEGIN")
            self._tx_owner = owner

    def commit(self, owner: object) -> None:
        with self.lock:
            if self._tx_owner is owner:
                if self._conn.in_transaction:
                    self._conn.execute("COMMIT")
                self._tx_owner = None

    def rollback(self, owner: object) -> None:
        with self.lock:
            if self._tx_owner is owner:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                self._tx_owner = None

    def prepare_write(self, owner: object, transactional: bool) -> None:
        """Called before a write: open ``owner``'s transaction, or commit someone else's."""
        with self.lock:
            if transactional:
                self.begin(owner)
            else:
                self._end_foreign(owner)

    def savepoint(self, owner: object, statement: str) -> None:
        """``SAVEPOINT x`` / ``RELEASE x`` / ``ROLLBACK TO x`` inside ``owner``'s transaction."""
        with self.lock:
            if statement.upper().startswith("SAVEPOINT"):
                self.begin(owner)
            elif self._tx_owner is not owner:
                return
            self._conn.execute(statement)

    def in_transaction(self, owner: object) -> bool:
        return self._tx_owner is owner

    def _end_foreign(self, owner: object) -> None:
        if self._tx_owner is not None and self._tx_owner is not owner:
            if self._conn.in_transaction:
                self._conn.execute("COMMIT")
            self._tx_owner = None

    def tables(self) -> List[str]:
        with self.lock:
            return [r[0] for r in self._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")]

    def clear(self) -> None:
        with self.lock:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            self._tx_owner = None
            for table in self.tables():
                self._conn.execute(f'DROP TABLE IF EXISTS "{table}"')

    def close(self) -> None:
        with self.lock:
            if self._conn.in_transaction:
                self._conn.execute("COMMIT")
            self._tx_owner = None
            self._conn.close()


# ---------------------------------------------------------------------------
# Executor
# ---------------------------------------------------------------------------

class SQLiteExecutor:
    """Drop-in replacement for the old regex based ``MockSQLExecutor``."""

    def __init__(self, database: SQLiteDatabase, driver: str = "unknown", defaults: Optional[dict] = None,
                 strict: Callable[[], bool] = lambda: False) -> None:
        self.database = database
        self._driver = driver
        self._defaults = defaults
        self._strict = strict

    def execute(self, sql: str, params: Any = None) -> MockQueryResult:
        text = str(sql).strip().rstrip(";").strip()
        upper = " ".join(text.split()).upper()
        if not upper:
            return MockQueryResult([], rowcount=-1)
        if upper.startswith("CALL "):
            op = get_operation_defaults("callproc", self._defaults)
            return MockQueryResult(op.get("rows", []), rowcount=op.get("rowcount", 0))
        if upper.startswith(_NOOP_PREFIXES) or upper in ("BEGIN", "COMMIT", "ROLLBACK", "END"):
            return MockQueryResult([], rowcount=-1)
        if upper.startswith("TRUNCATE"):
            return self._truncate(text)

        translated, bound = translate(text, params)
        try:
            return self.database.run(translated, bound)
        except sqlite3.IntegrityError as exc:
            raise _driver_error(self._driver, "IntegrityError", str(exc)) from exc
        except (sqlite3.Error, ValueError) as exc:
            if self._strict():
                raise _driver_error(self._driver, "ProgrammingError", str(exc)) from exc
            _log.warning("SQL statement not supported by the mock – returning an empty result",
                         extra={"mm_database": self.database.name, "mm_sql": text[:200],
                                "mm_error": str(exc)})
            return MockQueryResult([], rowcount=0)

    def _truncate(self, text: str) -> MockQueryResult:
        m = re.match(r"TRUNCATE\s+(?:TABLE\s+)?(.+?)(?:\s+(?:RESTART|CONTINUE)\s+IDENTITY)?(?:\s+(?:CASCADE|RESTRICT))?$",
                     text, re.IGNORECASE | re.DOTALL)
        total = 0
        for table in (t.strip() for t in (m.group(1) if m else "").split(",") if t.strip()):
            total += max(self.execute(f"DELETE FROM {table}").rowcount, 0)
        return MockQueryResult([], rowcount=total)


def _driver_error(driver: str, kind: str, message: str) -> Exception:
    """An exception of the intercepted driver's own class (``psycopg2.IntegrityError`` …)."""
    from mockmesh.core.errors import mark_service_error

    return mark_service_error(_native_error(driver, kind, message))


def _native_error(driver: str, kind: str, message: str) -> Exception:
    candidates = {
        "IntegrityError": ("IntegrityError", "IntegrityConstraintViolationError"),
        "ProgrammingError": ("ProgrammingError", "PostgresSyntaxError"),
    }[kind]
    for module_name in (driver, driver.split(".")[0], f"{driver}.errors", f"{driver}.exceptions"):
        try:
            module = importlib.import_module(module_name)
        except ImportError:
            continue
        for attr in candidates:
            cls = getattr(module, attr, None)
            if isinstance(cls, type) and issubclass(cls, Exception):
                try:
                    return cls(message)
                except Exception:  # pragma: no cover – exotic constructors
                    continue
    return getattr(sqlite3, kind)(message)


def database_path(workspace: Optional[Path], name: str) -> Optional[Path]:
    if workspace is None:
        return None
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", name) or "mock"
    return Path(workspace) / "sql" / "databases" / f"{safe}.sqlite3"


__all__: Sequence[str] = ("SQLiteDatabase", "SQLiteExecutor", "translate", "database_path")
