from __future__ import annotations

import importlib
import itertools
import re
import sqlite3
import threading
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Tuple

from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.call import Call
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.common import DONE, AsyncAdapter, Done, resolved
from mockmesh.interceptors.sql.common import (
    MockQueryResult,
    MockSQLExecutor,
    get_connection_defaults,
    get_engines,
    get_operation_defaults,
    load_sql_defaults,
    merge_overrides,
)
from mockmesh.interceptors.sql.sqlite_backend import SQLiteDatabase, SQLiteExecutor, database_path
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.sql")


class _DictRow(dict):
    """A row as ``{column: value}`` that also answers ``row[0]``, as psycopg2's ``DictRow`` does."""

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, int) and not dict.__contains__(self, key):
            return list(self.values())[key]
        return dict.__getitem__(self, key)


def _wants_dicts(*choices: Any) -> Optional[bool]:
    """``True`` for a dict cursor / row factory (``DictCursor``, ``RealDictCursor``, ``dict_row`` …),
    ``False`` for another one, ``None`` if none was given."""
    for choice in choices:
        if choice is None or isinstance(choice, str):  # a str is a server-side cursor's name
            continue
        name = getattr(choice, "__name__", "") or type(choice).__name__
        return "dict" in name.lower()
    return None


class MockCursor:

    def __init__(self, executor: MockSQLExecutor,
                 defaults: Optional[dict] = None, *, driver: str = "", dict_rows: bool = False) -> None:
        self._executor   = executor
        self._defaults   = defaults
        self._driver     = driver
        self._dict_rows  = dict_rows
        self._result:    Optional[MockQueryResult] = None
        self.description: Optional[List[Tuple]] = None
        self.rowcount:   int = -1
        self.lastrowid:  Optional[int] = None
        self.arraysize:  int = 1

    def execute(self, sql: str, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        """Run ``sql``. Returns what the driver's ``execute`` returns: the row count
        (pymysql, aiomysql), the cursor (psycopg 3), or ``None``."""
        self._result      = self._executor.execute(sql, params)
        self.description  = self._result.description
        self.rowcount     = self._result.rowcount
        self.lastrowid    = self._result.lastrowid
        if self._driver in ("pymysql", "aiomysql"):
            return max(self.rowcount, 0)
        return self if self._driver == "psycopg" else None

    def executemany(self, sql: str, seq_of_params: Any, *args: Any, **kwargs: Any) -> Any:
        count = 0
        for params in seq_of_params:
            result = self._executor.execute(sql, params)
            count += max(result.rowcount, 0)
        self.rowcount = count
        return count if self._driver in ("pymysql", "aiomysql") else None

    def _row(self, row: Any) -> Any:
        if row is None or not self._dict_rows or not self.description:
            return row
        return _DictRow(zip([d[0] for d in self.description], row))

    def callproc(self, procname: str, params: Any = None) -> None:
        op = get_operation_defaults("callproc", self._defaults)
        self._result = MockQueryResult(
            op.get("rows", []),
            rowcount=op.get("rowcount", 0),
        )
        self.rowcount = self._result.rowcount

    def fetchone(self) -> Any:
        return self._row(self._result.fetchone()) if self._result else None

    def fetchmany(self, size: Optional[int] = None) -> List[Any]:
        n = size if size is not None else self.arraysize
        return [self._row(r) for r in self._result.fetchmany(n)] if self._result else []

    def fetchall(self) -> List[Any]:
        return [self._row(r) for r in self._result.fetchall()] if self._result else []

    def __iter__(self) -> Iterator[Any]:
        while True:
            row = self.fetchone()
            if row is None:
                return
            yield row

    def close(self) -> None:
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def fetchone_dict(self) -> Optional[Dict[str, Any]]:
        row = self.fetchone()
        if row is None or self.description is None:
            return None
        return dict(row) if isinstance(row, dict) else dict(zip([d[0] for d in self.description], row))

    def fetchall_dict(self) -> List[Dict[str, Any]]:
        if not self.description:
            return []
        cols = [d[0] for d in self.description]
        return [dict(row) if isinstance(row, dict) else dict(zip(cols, row)) for row in self.fetchall()]


class _HookedExecutor:
    """Runs every statement through the shared pipeline.

    Handlers are matched by statement verb (``"SELECT"``) or by the whole
    whitespace-normalised statement (globs allowed) and receive ``sql``,
    ``params``, ``database`` and ``driver``. They – and the ``body`` of a
    matching ``sql`` rule – may return a list of dicts (rows with column
    names), a list of tuples, a row count (int), or ``None`` to let the
    built-in executor run. Rules match ``statement``, ``operation`` (verb),
    ``database`` and ``driver``.
    """

    def __init__(self, executor: MockSQLExecutor, plugin: "SqlInterceptor", database: str, driver: str) -> None:
        self._executor = executor
        self._plugin = plugin
        self._database = database
        self._driver = driver

    def execute(self, sql: str, params: Any = None) -> MockQueryResult:
        text = " ".join(str(sql).split())
        verb = text.split(" ", 1)[0].upper() if text else ""
        call = Call(
            provider="sql", operation=verb or "EXECUTE", service=self._driver, target=self._database,
            fields={"statement": text, "operation": verb, "database": self._database, "driver": self._driver},
            params=params, aliases=(text,),
            context={"sql": sql, "params": params, "database": self._database, "driver": self._driver},
        )
        return self._plugin.intercept(
            call.operation, self._executor.execute, sql, params,
            call=call,
            adapt=_to_query_result,
            from_rule=lambda rule: _to_query_result(rule.body if rule.body is not None else []),
            generic=MockQueryResult([], rowcount=0),
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)


def _to_query_result(result: Any) -> MockQueryResult:
    if isinstance(result, MockQueryResult):
        return result
    if isinstance(result, int) and not isinstance(result, bool):
        return MockQueryResult([], rowcount=result)
    rows = list(result) if isinstance(result, (list, tuple)) else [result]
    if rows and isinstance(rows[0], dict):
        cols = list(rows[0].keys())
        description = [(c, None, None, None, None, None, None) for c in cols]
        return MockQueryResult([tuple(r.get(c) for c in cols) for r in rows], description, rowcount=len(rows))
    return MockQueryResult([tuple(r) if isinstance(r, (list, tuple)) else (r,) for r in rows],
                           rowcount=len(rows))


_WRITE_VERBS = frozenset({"INSERT", "UPDATE", "DELETE", "REPLACE", "MERGE", "UPSERT", "CREATE", "DROP", "ALTER",
                          "TRUNCATE", "RENAME", "COMMENT", "GRANT", "REVOKE"})
_DDL_VERBS = frozenset({"CREATE", "DROP", "ALTER", "TRUNCATE", "RENAME"})


class _TransactionalExecutor:
    """Gives each statement to the connection's transaction logic, then to the executor."""

    def __init__(self, executor: Any, connection: "MockConnection") -> None:
        self._executor = executor
        self._connection = connection

    def execute(self, sql: str, params: Any = None) -> MockQueryResult:
        self._connection._before_statement(str(sql))
        return self._executor.execute(sql, params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)


class _Autocommit:
    """``conn.autocommit`` – a flag (psycopg, mysql-connector) that can also be called (pymysql)."""

    def __init__(self, connection: "MockConnection") -> None:
        self._connection = connection

    def __bool__(self) -> bool:
        return self._connection._autocommit

    def __eq__(self, other: object) -> bool:
        return bool(self) == other

    def __hash__(self) -> int:
        return hash(bool(self))

    def __call__(self, value: bool) -> Done:  # pymysql ``conn.autocommit(True)``; aiomysql awaits it
        self._connection.autocommit = value
        return DONE

    def __repr__(self) -> str:
        return repr(bool(self))


class _Transaction:
    """``conn.transaction()`` – asyncpg (``async with``, or ``start()`` / ``commit()`` /
    ``rollback()``) and psycopg 3 (``with`` / ``async with``).

    A block opened while a transaction is already running is a savepoint, as
    in both drivers: leaving it releases the savepoint or rolls back to it.
    """

    _ids = itertools.count(1)

    def __init__(self, connection: "MockConnection") -> None:
        self._connection = connection
        self._savepoint: Optional[str] = None
        self._active = False

    def _start(self) -> None:
        conn = self._connection
        if conn.in_transaction:
            self._savepoint = f"mockmesh_sp_{next(self._ids)}"
            conn._savepoint(f"SAVEPOINT {self._savepoint}")
        else:
            conn.begin()
        self._active = True

    def _finish(self, ok: bool) -> None:
        if not self._active:
            return
        self._active = False
        conn = self._connection
        if self._savepoint:
            if not ok:
                conn._savepoint(f"ROLLBACK TO SAVEPOINT {self._savepoint}")
            conn._savepoint(f"RELEASE SAVEPOINT {self._savepoint}")
        elif ok:
            conn.commit()
        else:
            conn.rollback()

    async def start(self) -> None:
        self._start()

    async def commit(self) -> None:
        self._finish(True)

    async def rollback(self) -> None:
        self._finish(False)

    def __enter__(self) -> "_Transaction":
        self._start()
        return self

    def __exit__(self, exc_type: Any, *_: Any) -> None:
        self._finish(exc_type is None)

    async def __aenter__(self) -> "_Transaction":
        self._start()
        return self

    async def __aexit__(self, exc_type: Any, *_: Any) -> None:
        self._finish(exc_type is None)


_AsyncTransaction = _Transaction  # the 0.2 development name


class MockConnection:
    """A DB-API style connection to a mocked database.

    Transactions behave like the real drivers': with ``autocommit`` off (the
    DB-API default) the first write opens a transaction, ``commit()`` keeps it
    and ``rollback()`` undoes it; ``BEGIN`` / ``COMMIT`` / ``ROLLBACK`` /
    ``SAVEPOINT`` statements work too. Differences from a real server: other
    connections in the same process see uncommitted rows, a write from another
    connection commits the open transaction first, and ``close()`` keeps
    uncommitted writes instead of discarding them.
    """

    def __init__(self, storage: "StorageManager",
                 database: Optional[str] = None,
                 driver: str = "unknown",
                 defaults: Optional[dict] = None,
                 plugin: Optional["SqlInterceptor"] = None,
                 autocommit: Optional[bool] = None,
                 dict_rows: bool = False) -> None:
        self._storage  = storage
        self._dict_rows = dict_rows
        self._defaults = defaults
        conn = get_connection_defaults(defaults)
        self._database = database or conn.get("default_database", "mock")
        self._driver   = driver
        self._executor: Any
        self._db: Optional[SQLiteDatabase] = None
        self._token = object()  # identifies this connection's transaction without keeping it alive
        if plugin is not None:
            sqlite_executor = plugin.executor_for(self._database, driver)
            self._db = sqlite_executor.database
            self._executor = _TransactionalExecutor(
                _HookedExecutor(sqlite_executor, plugin, self._database, driver), self)
        else:  # stand-alone use keeps the legacy storage-backed executor
            self._executor = MockSQLExecutor(storage, self._database, defaults)
        self._closed   = False
        if autocommit is None:  # asyncpg runs every statement in its own transaction unless told otherwise
            autocommit = driver == "asyncpg" or bool(conn.get("autocommit", False))
        self._autocommit = bool(autocommit)
        _log.debug("SQL mock connection opened",
                   extra={"mm_driver": driver, "mm_database": self._database})

    def cursor(self, *args: Any, **kwargs: Any) -> MockCursor:
        """A cursor; dict rows with ``DictCursor`` / ``RealDictCursor`` / ``dict_row`` /
        ``dictionary=True``, or when the connection was opened with one."""
        dicts = True if kwargs.get("dictionary") else _wants_dicts(
            args[0] if args else None, kwargs.get("cursor"), kwargs.get("cursorclass"),
            kwargs.get("cursor_factory"), kwargs.get("row_factory"))
        return MockCursor(self._executor, self._defaults, driver=self._driver,
                          dict_rows=self._dict_rows if dicts is None else dicts)

    @property
    def closed(self) -> bool:
        return self._closed

    def ping(self, *args: Any, **kwargs: Any) -> None:
        return None

    # -- transactions --------------------------------------------------------

    @property
    def autocommit(self) -> Any:
        return _Autocommit(self)

    @autocommit.setter
    def autocommit(self, value: Any) -> None:
        value = bool(value)
        if value and not self._autocommit:
            self.commit()  # switching autocommit on ends the open transaction
        self._autocommit = value

    def get_autocommit(self) -> bool:  # pymysql
        return self._autocommit

    def commit(self) -> None:
        if self._db is not None:
            self._db.commit(self._token)

    def rollback(self) -> None:
        if self._db is not None:
            self._db.rollback(self._token)

    def begin(self) -> None:
        if self._db is not None:
            self._db.begin(self._token)

    start_transaction = begin  # mysql-connector

    @property
    def in_transaction(self) -> bool:  # mysql-connector
        return self._db is not None and self._db.in_transaction(self._token)

    def transaction(self, *args: Any, **kwargs: Any) -> _Transaction:  # asyncpg, psycopg 3
        return _Transaction(self)

    def _savepoint(self, statement: str) -> None:
        if self._db is None:
            return
        try:
            self._db.savepoint(self._token, statement)
        except sqlite3.Error as exc:
            _log.debug("Savepoint statement ignored", extra={"mm_sql": statement[:200], "mm_error": str(exc)})

    def _before_statement(self, sql: str) -> None:
        if self._db is None:
            return
        upper = " ".join(sql.split()).upper().rstrip(";")
        verb = upper.split(" ", 1)[0] if upper else ""
        if verb in ("BEGIN", "START"):
            self.begin()
        elif verb in ("COMMIT", "END"):
            self.commit()
        elif verb == "ROLLBACK" and " TO " not in f" {upper} ":
            self.rollback()
        elif verb in ("SAVEPOINT", "RELEASE") or verb == "ROLLBACK":
            self._savepoint(" ".join(sql.split()).rstrip(";"))
        elif verb in _WRITE_VERBS or (verb == "WITH" and re.search(r"\b(INSERT|UPDATE|DELETE)\b", upper)):
            if verb in _DDL_VERBS and "mysql" in self._driver:
                self.commit()  # MySQL commits around DDL
                self._db.prepare_write(self._token, transactional=False)
            else:
                self._db.prepare_write(self._token, transactional=not self._autocommit)

    # -- lifecycle -----------------------------------------------------------

    def close(self) -> None:
        if not self._closed:
            self.commit()  # lenient: a real server would discard uncommitted writes
        self._closed = True
        _log.debug("SQL mock connection closed",
                   extra={"mm_driver": self._driver, "mm_database": self._database})

    def __del__(self) -> None:
        try:
            if not self._closed and self._db is not None:
                self._db.commit(self._token)
        except Exception:  # noqa: BLE001 – interpreter shutdown, closed database …
            pass

    def __enter__(self) -> "MockConnection":
        return self

    def __exit__(self, exc_type: Any, *_: Any) -> None:
        if exc_type is not None:
            self.rollback()
        else:
            self.commit()
        self.close()

    def set_session(self, *args: Any, **kwargs: Any) -> None:
        pass

    def set_isolation_level(self, level: Any) -> None:
        pass

    def get_dsn_parameters(self) -> Dict[str, str]:
        conn = get_connection_defaults(self._defaults)
        return {
            "dbname": self._database,
            "host": conn.get("default_host", "localhost"),
        }

    async def __aenter__(self) -> "MockConnection":
        return self

    async def __aexit__(self, exc_type: Any, *_: Any) -> None:
        self.__exit__(exc_type)

    # -- asyncpg ---------------------------------------------------------------

    async def execute(self, sql: str, *args: Any, **_: Any) -> str:
        params = list(args) if args else None
        self._executor.execute(sql, params)
        return "OK"

    async def executemany(self, sql: str, args: Any, **_: Any) -> None:
        for params in args:
            self._executor.execute(sql, list(params))

    async def fetch(self, sql: str, *args: Any) -> List[Dict]:
        params = list(args) if args else None
        result = self._executor.execute(sql, params)
        if not result.description:
            return []
        cols = [d[0] for d in result.description]
        return [dict(zip(cols, row)) for row in result.fetchall()]

    async def fetchrow(self, sql: str, *args: Any) -> Optional[Dict]:
        rows = await self.fetch(sql, *args)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, *args: Any) -> Any:
        row = await self.fetchrow(sql, *args)
        if row is None:
            return None
        return next(iter(row.values()))


class _PsycopgConnection(MockConnection):
    """psycopg 3: ``conn.execute()`` runs a statement and returns the cursor."""

    def execute(self, query: str, params: Any = None, **_: Any) -> MockCursor:  # type: ignore[override]
        cursor = self.cursor()
        cursor.execute(query, params)
        return cursor


class _AsyncCursor(AsyncAdapter):
    """aiomysql / psycopg ``AsyncCursor``: ``await cur.execute(…)``, ``await cur.fetchall()``,
    ``async for row in cur``, ``async with conn.cursor() as cur`` and aiomysql's ``await conn.cursor()``."""

    async def execute(self, sql: str, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        result = self._inner.execute(sql, params)
        return self if result is self._inner else result

    def __await__(self) -> Any:
        return resolved(self).__await__()


class _AsyncConnection(AsyncAdapter):
    """An aiomysql connection or a psycopg ``AsyncConnection`` over a :class:`MockConnection`.

    ``await aiomysql.connect(…)`` and ``async with aiomysql.connect(…)`` both work.
    """

    def cursor(self, *args: Any, **kwargs: Any) -> _AsyncCursor:
        return _AsyncCursor(self._inner.cursor(*args, **kwargs))

    async def execute(self, query: str, params: Any = None, **_: Any) -> _AsyncCursor:  # psycopg
        cursor = self.cursor()
        await cursor.execute(query, params)
        return cursor

    @property
    def autocommit(self) -> Any:  # a flag; aiomysql's ``await conn.autocommit(True)`` works too
        return self._inner.autocommit

    @autocommit.setter
    def autocommit(self, value: Any) -> None:
        self._inner.autocommit = value

    async def set_autocommit(self, value: bool) -> None:  # psycopg
        self._inner.autocommit = value

    def get_autocommit(self) -> bool:  # aiomysql
        return self._inner.get_autocommit()

    def transaction(self, *args: Any, **kwargs: Any) -> _Transaction:  # psycopg
        return self._inner.transaction()

    def close(self) -> Done:  # sync in aiomysql, awaited in psycopg
        self._inner.close()
        return DONE

    async def ensure_closed(self) -> None:  # aiomysql
        self._inner.close()

    def __await__(self) -> Any:
        return resolved(self).__await__()

    async def __aexit__(self, exc_type: Any, *_: Any) -> None:
        self._inner.__exit__(exc_type)


class _Acquire:
    """``pool.acquire()``: awaited, or used as ``async with pool.acquire() as conn``."""

    def __init__(self, pool: "_Pool") -> None:
        self._pool = pool
        self._conn: Any = None

    def _get(self) -> Any:
        if self._conn is None:
            self._conn = self._pool._connect()
        return self._conn

    def __await__(self) -> Any:
        return resolved(self._get()).__await__()

    async def __aenter__(self) -> Any:
        return self._get()

    async def __aexit__(self, *_: Any) -> None:
        self._pool.release(self._conn)


class _Pool:
    """``aiomysql.create_pool`` / ``asyncpg.create_pool``: every ``acquire()`` opens a mock connection.

    The pool is awaitable and an async context manager, as in both drivers;
    ``release`` closes the connection (keeping its writes, as ``close()`` does).
    """

    def __init__(self, connect: Callable[[], Any]) -> None:
        self._connect = connect
        self._closed = False

    def acquire(self, *args: Any, **kwargs: Any) -> _Acquire:
        return _Acquire(self)

    def release(self, conn: Any, *args: Any, **kwargs: Any) -> Done:
        close = getattr(conn, "close", None)
        if callable(close):
            close()
        return DONE

    def close(self) -> Done:  # sync in aiomysql, awaited in asyncpg
        self._closed = True
        return DONE

    def terminate(self) -> None:
        self._closed = True

    async def wait_closed(self) -> None:
        pass

    @property
    def closed(self) -> bool:
        return self._closed

    # asyncpg: ``await pool.fetch(…)`` etc. run on a connection of their own
    async def _run(self, method: str, *args: Any, **kwargs: Any) -> Any:
        conn = self._connect()
        try:
            return await getattr(conn, method)(*args, **kwargs)
        finally:
            self.release(conn)

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        return await self._run("execute", *args, **kwargs)

    async def executemany(self, *args: Any, **kwargs: Any) -> Any:
        return await self._run("executemany", *args, **kwargs)

    async def fetch(self, *args: Any, **kwargs: Any) -> Any:
        return await self._run("fetch", *args, **kwargs)

    async def fetchrow(self, *args: Any, **kwargs: Any) -> Any:
        return await self._run("fetchrow", *args, **kwargs)

    async def fetchval(self, *args: Any, **kwargs: Any) -> Any:
        return await self._run("fetchval", *args, **kwargs)

    def __await__(self) -> Any:
        return resolved(self).__await__()

    async def __aenter__(self) -> "_Pool":
        return self

    async def __aexit__(self, *_: Any) -> None:
        self.close()


_DRIVERS: List[Tuple[str, str, str]] = [
    ("psycopg2",        "connect",  "database"),
    ("psycopg",         "connect",  "dbname"),
    ("pymysql",         "connect",  "database"),
    ("mysql.connector", "connect",  "database"),
    ("aiomysql",        "connect",  "db"),
]


class SqlInterceptor(BasePlugin):
    """Replaces the ``connect`` functions of psycopg2, psycopg (sync and
    ``AsyncConnection``), pymysql, mysql-connector, aiomysql and asyncpg – and the
    aiomysql / asyncpg ``create_pool`` – with an in-process SQL mock."""

    name = "sql"
    rule_fields = MATCH_FIELDS["sql"]

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)
        self._defaults: Optional[dict] = None
        self._databases: Dict[str, SQLiteDatabase] = {}
        self._db_lock = threading.Lock()

    @property
    def _storage(self) -> Optional["StorageManager"]:  # backwards compatibility
        return self.storage

    def patch(self) -> None:
        base = load_sql_defaults()
        self._defaults = merge_overrides(base, self.defaults) if self.defaults else base
        patched = []
        for module_name, attr, db_kwarg in _DRIVERS:
            try:
                mod = importlib.import_module(module_name)
            except ImportError:
                continue
            if getattr(mod, attr, None) is None:
                continue
            connect = self._make_connect(db_kwarg, module_name)
            self._patches.patch(mod, attr, connect)
            patched.append(f"{module_name}.{attr}")
            if module_name == "aiomysql" and hasattr(mod, "create_pool"):
                self._patches.patch(mod, "create_pool", _pool_factory(connect))
                patched.append("aiomysql.create_pool")
            if module_name == "psycopg" and hasattr(mod, "AsyncConnection"):
                self._patches.patch(mod.AsyncConnection, "connect",
                                    classmethod(_async_connect(self._make_connect(db_kwarg, "psycopg_async"))))
                patched.append("psycopg.AsyncConnection.connect")
        try:
            import asyncpg  # type: ignore

            asyncpg_connect = self._make_asyncpg_connect()
            self._patches.patch(asyncpg, "connect", asyncpg_connect)
            self._patches.patch(asyncpg, "create_pool", _pool_factory(
                lambda *a, **kw: self._asyncpg_connection(a, kw)))
            patched.extend(["asyncpg.connect", "asyncpg.create_pool"])
        except ImportError:
            pass
        _log.info("SQL interceptor activated", extra={"mm_patched": patched})

    def unpatch(self) -> None:
        with self._db_lock:
            for db in self._databases.values():
                db.close()
            self._databases.clear()
        self._defaults = None

    def reset(self) -> None:
        """Drop every table of every mocked database."""
        with self._db_lock:
            for db in self._databases.values():
                db.clear()
            folder = database_path(self._workspace(), "x")
            if folder is not None and folder.parent.is_dir():
                open_paths = {db.path for db in self._databases.values()}
                for file in folder.parent.glob("*.sqlite3"):
                    if file not in open_paths:
                        file.unlink()

    # -- databases -----------------------------------------------------------

    def _workspace(self) -> Any:
        return self.storage.workspace if self.storage_ready else None

    def database(self, name: str, driver: str = "") -> SQLiteDatabase:
        """The SQLite database backing mocked database ``name`` (created on first use)."""
        with self._db_lock:
            db = self._databases.get(name)
            if db is None:
                engine = "mysql" if any(d in driver for d in ("mysql", "pymysql")) else "postgres"
                version = (get_engines(self._defaults).get(engine) or {}).get("version", "")
                label = f"{'MySQL' if engine == 'mysql' else 'PostgreSQL'} {version}".strip()
                db = self._databases[name] = SQLiteDatabase(name, database_path(self._workspace(), name), label)
            return db

    def executor_for(self, name: str, driver: str) -> SQLiteExecutor:
        def strict() -> bool:
            return self.strict or bool(self.fallback_config and self.fallback_config.effective_mode("sql") == "error")

        return SQLiteExecutor(self.database(name, driver), driver, self._defaults, strict=strict)

    def _database_name(self, args: tuple, kwargs: dict, db_kwarg: str) -> str:
        default_db = get_connection_defaults(self._defaults).get("default_database", "mock")
        db = kwargs.get(db_kwarg) or kwargs.get("dbname") or kwargs.get("db") or kwargs.get("database") \
            or (args[0] if args else default_db)
        if isinstance(db, str) and "://" in db:
            db = db.split("/")[-1].split("?")[0] or default_db
        elif isinstance(db, str) and "=" in db:  # libpq "dbname=x user=y" connection string
            parts = dict(p.split("=", 1) for p in db.split() if "=" in p)
            db = parts.get("dbname") or parts.get("database") or default_db
        return str(db)

    def _make_connect(self, db_kwarg: str, driver: str) -> Any:
        """``driver.connect(…)``; ``driver`` is the module name (``psycopg_async`` for ``AsyncConnection``)."""
        plugin = self
        name = "psycopg" if driver == "psycopg_async" else driver

        def connect(*args: Any, **kwargs: Any) -> Any:
            db = plugin._database_name(args, kwargs, db_kwarg)
            _log.info("SQL connect intercepted", extra={"mm_driver": driver, "mm_db": db})
            autocommit = kwargs.get("autocommit")
            dicts = _wants_dicts(kwargs.get("cursorclass"), kwargs.get("cursor_factory"), kwargs.get("row_factory"))
            cls = _PsycopgConnection if driver == "psycopg" else MockConnection
            conn = cls(plugin.storage, database=db, driver=name,  # type: ignore[arg-type]
                       defaults=plugin._defaults, plugin=plugin,
                       autocommit=None if autocommit is None else bool(autocommit), dict_rows=bool(dicts))
            return _AsyncConnection(conn) if driver in ("aiomysql", "psycopg_async") else conn

        return connect

    def _asyncpg_connection(self, args: tuple, kwargs: dict) -> MockConnection:
        db = self._database_name(args, kwargs, "database")
        _log.info("asyncpg connect intercepted", extra={"mm_db": db})
        return MockConnection(self.storage, database=db, driver="asyncpg",  # type: ignore[arg-type]
                              defaults=self._defaults, plugin=self)

    def _make_asyncpg_connect(self) -> Any:
        plugin = self

        async def connect(*args: Any, **kwargs: Any) -> MockConnection:
            return plugin._asyncpg_connection(args, kwargs)

        return connect


def _pool_factory(connect: Callable[..., Any]) -> Callable[..., _Pool]:
    """``create_pool(…)``; the pool's connections use the same arguments."""

    def create_pool(*args: Any, **kwargs: Any) -> _Pool:
        for key in ("minsize", "maxsize", "min_size", "max_size", "pool_recycle", "loop", "echo", "init", "setup",
                    "max_queries", "max_inactive_connection_lifetime", "connection_class", "record_class"):
            kwargs.pop(key, None)
        return _Pool(lambda: connect(*args, **kwargs))

    return create_pool


def _async_connect(connect: Callable[..., Any]) -> Callable[..., Any]:
    """``psycopg.AsyncConnection.connect`` (a classmethod coroutine)."""

    def factory(cls: Any, *args: Any, **kwargs: Any) -> Any:
        return connect(*args, **kwargs)  # awaitable: awaiting it gives the connection

    return factory
