from __future__ import annotations

import fnmatch
import functools
import time
from typing import TYPE_CHECKING, Any, Optional

from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.client_adapter import command
from mockmesh.interceptors.common import AsyncAdapter
from mockmesh.plugins.base import BasePlugin


def _enc(value: Any) -> str:
    """Value/key -> stored text (bytes round-trip exactly, like real Redis)."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", "surrogateescape")
    return str(value)


def _to_bytes(value: Any) -> bytes:
    if isinstance(value, bytes):
        return value
    if value is None:
        return b""
    return str(value).encode("utf-8", "surrogateescape")


def _decode(value: Any) -> Any:
    """Apply ``decode_responses=True`` to a command result."""
    if isinstance(value, bytes):
        return value.decode("utf-8", "surrogateescape")
    if isinstance(value, list):
        return [_decode(v) for v in value]
    if isinstance(value, tuple):
        return tuple(_decode(v) for v in value)
    if isinstance(value, set):
        return {_decode(v) for v in value}
    if isinstance(value, dict):
        return {_decode(k): _decode(v) for k, v in value.items()}
    return value


def _seconds(value: Any) -> float:
    """Seconds from an int/float or ``datetime.timedelta``."""
    total = getattr(value, "total_seconds", None)
    return float(total()) if callable(total) else float(value)


def _expiry(entry: Optional[dict]) -> dict:
    """The TTL fields of ``entry`` (kept when a command rewrites the value)."""
    if not entry:
        return {"ttl": -1}
    return {"ttl": entry.get("ttl", -1), "expires_at": entry.get("expires_at")}


def _to_wire(value: Any) -> Any:
    """A handler/rule result as redis-py would return it (strings as bytes)."""
    if isinstance(value, str):
        return value.encode("utf-8", "surrogateescape")
    if isinstance(value, (list, tuple)):
        return [_to_wire(v) for v in value]
    if isinstance(value, set):
        return {_to_wire(v) for v in value}
    if isinstance(value, dict):
        return {_to_wire(k): _to_wire(v) for k, v in value.items()}
    return value


def _command(fn: Any) -> Any:
    """Run a Redis command through the pipeline (``register_handler("redis", "GET")``,
    ``"GET:feature:*"``; rules match ``operation``, ``key`` and ``db``) and honour
    ``decode_responses``."""
    name = fn.__name__.upper()

    @functools.wraps(fn)
    def wrapper(self: "_MockRedis", *args: Any, **kwargs: Any) -> Any:
        first = args[0] if args else kwargs.get("name", "")
        key = _enc(first) if isinstance(first, (str, bytes)) else ""
        result = command(
            self._plugin, "redis", name, lambda: fn(self, *args, **kwargs),
            target=key, fields={"key": key, "db": self._db},
            params={"args": list(args), "kwargs": kwargs}, aliases=(f"{name}:{key}" if key else "",),
            context={"command": name, "key": key, "args": args, "kwargs": kwargs, "db": self._db},
            adapt=_to_wire, from_rule=lambda rule: _to_wire(rule.body),
        )
        return _decode(result) if self.decode_responses else result

    return wrapper


if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.redis")


class _MockPipeline:

    def __init__(self, mock_redis: "_MockRedis") -> None:
        self._redis = mock_redis
        self._commands: list[tuple[str, tuple, dict]] = []

    def __getattr__(self, name: str):
        if hasattr(self._redis, name) and callable(getattr(self._redis, name)):
            def _queue(*args: Any, **kwargs: Any) -> "_MockPipeline":
                self._commands.append((name, args, kwargs))
                return self
            return _queue
        raise AttributeError(name)

    def execute(self) -> list:
        results = []
        for name, args, kwargs in self._commands:
            fn = getattr(self._redis, name)
            results.append(fn(*args, **kwargs))
        self._commands.clear()
        return results

    def __enter__(self) -> "_MockPipeline":
        return self

    def __exit__(self, *args: Any) -> None:
        pass


class _MockRedis:

    """In-process stand-in for ``redis.Redis`` (strings, hashes, lists, sets, TTLs, pipelines).

    Values are kept in the workspace storage; ``decode_responses=True`` is honoured.
    """

    _plugin: Any = None

    def __init__(self, host: str = "localhost", port: int = 6379, db: int = 0,
                 _storage: "StorageManager | None" = None, **kwargs: Any) -> None:
        self._db = db
        self._sm = _storage
        self._collection = f"redis_{db}"
        self.decode_responses = bool(kwargs.get("decode_responses", False))

    def _cache(self):
        return self._sm.cache

    def _get_entry(self, name: str) -> Optional[dict]:
        entry = self._cache().get(self._collection, _enc(name))
        if entry is not None and entry.get("expires_at") is not None and entry["expires_at"] <= time.time():
            self._del_entry(name)
            return None
        return entry

    def _put_entry(self, name: str, entry: dict) -> None:
        ttl = entry.get("ttl", -1)
        if ttl is None or ttl < 0:
            entry.pop("expires_at", None)
        elif entry.get("expires_at") is None:
            entry["expires_at"] = time.time() + ttl
        self._cache().put(self._collection, _enc(name), entry)

    def _del_entry(self, name: str) -> bool:
        return self._cache().delete(self._collection, _enc(name))

    def _all_keys(self) -> list[str]:
        return [r["key"] for r in self._cache().list(self._collection) if self._get_entry(r["key"]) is not None]

    # ------------------------------------------------------------------
    # String operations
    # ------------------------------------------------------------------

    def set(self, name: str, value: Any, ex: Any = None, px: Any = None,
            nx: bool = False, xx: bool = False) -> bool:
        name = _enc(name)
        existing = self._get_entry(name)
        if nx and existing is not None:
            return False
        if xx and existing is None:
            return False
        ttl: float = -1
        if ex is not None:
            ttl = _seconds(ex)
        elif px is not None:
            ttl = _seconds(px) / 1000
        self._put_entry(name, {"type": "string", "value": _enc(value), "ttl": ttl})
        return True

    def get(self, name: str) -> Optional[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "string":
            return None
        return _to_bytes(entry["value"])

    def mset(self, mapping: dict) -> bool:
        for k, v in mapping.items():
            self.set(k, v)
        return True

    def mget(self, keys: list) -> list:
        return [self.get(k) for k in keys]

    def setnx(self, name: str, value: Any) -> bool:
        return self.set(name, value, nx=True)

    def setex(self, name: str, time: int, value: Any) -> bool:
        return self.set(name, value, ex=time)

    def incr(self, name: str, amount: int = 1) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None:
            val = amount
        else:
            val = int(entry["value"]) + amount
        self._put_entry(name, {"type": "string", "value": str(val), **_expiry(entry)})
        return val

    def decr(self, name: str, amount: int = 1) -> int:
        return self.incr(name, -amount)

    def append(self, name: str, value: Any) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None:
            new_val = _enc(value)
        else:
            new_val = str(entry["value"]) + _enc(value)
        self._put_entry(name, {"type": "string", "value": new_val, **_expiry(entry)})
        return len(new_val)

    # ------------------------------------------------------------------
    # Key operations
    # ------------------------------------------------------------------

    def delete(self, *names: str) -> int:
        count = 0
        for n in names:
            if self._del_entry(_enc(n)):
                count += 1
        return count

    def exists(self, *names: str) -> int:
        count = 0
        for n in names:
            if self._get_entry(_enc(n)) is not None:
                count += 1
        return count

    def keys(self, pattern: str = "*") -> list[bytes]:
        all_keys = self._all_keys()
        return [_to_bytes(k) for k in all_keys if fnmatch.fnmatch(k, pattern)]

    def type(self, name: str) -> str:
        entry = self._get_entry(_enc(name))
        if entry is None:
            return "none"
        return entry.get("type", "none")

    def expire(self, name: str, time: int) -> bool:
        entry = self._get_entry(_enc(name))
        if entry is None:
            return False
        entry["ttl"] = _seconds(time)
        entry.pop("expires_at", None)
        self._put_entry(_enc(name), entry)
        return True

    def pexpire(self, name: str, time: int) -> bool:
        return self.expire(name, _seconds(time) / 1000)

    def ttl(self, name: str) -> int:
        entry = self._get_entry(_enc(name))
        if entry is None:
            return -2
        if entry.get("expires_at") is None:
            return -1
        return max(0, round(entry["expires_at"] - time.time()))

    def pttl(self, name: str) -> int:
        entry = self._get_entry(_enc(name))
        if entry is None:
            return -2
        if entry.get("expires_at") is None:
            return -1
        return max(0, int((entry["expires_at"] - time.time()) * 1000))

    def persist(self, name: str) -> bool:
        entry = self._get_entry(_enc(name))
        if entry is None:
            return False
        entry["ttl"] = -1
        self._put_entry(_enc(name), entry)
        return True

    def rename(self, src: str, dst: str) -> bool:
        entry = self._get_entry(_enc(src))
        if entry is None:
            import redis

            raise redis.exceptions.ResponseError("no such key")
        self._del_entry(_enc(src))
        self._put_entry(_enc(dst), entry)
        return True

    def dbsize(self) -> int:
        return len(self._all_keys())

    def flushdb(self) -> bool:
        for k in self._all_keys():
            self._del_entry(k)
        return True

    def flushall(self) -> bool:
        collections = self._cache().list_collections()
        for col in collections:
            if col.startswith("redis_"):
                records = self._cache().list(col)
                for r in records:
                    self._cache().delete(col, r["key"])
        return True

    # ------------------------------------------------------------------
    # Hash operations
    # ------------------------------------------------------------------

    def hset(self, name: str, key: str = None, value: Any = None,
             mapping: dict = None) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "hash":
            entry = {"type": "hash", "value": {}, "ttl": -1}
        count = 0
        if key is not None and value is not None:
            if key not in entry["value"]:
                count += 1
            entry["value"][_enc(key)] = _enc(value)
        if mapping:
            for k, v in mapping.items():
                if _enc(k) not in entry["value"]:
                    count += 1
                entry["value"][_enc(k)] = _enc(v)
        self._put_entry(name, entry)
        return count

    def hget(self, name: str, key: str) -> Optional[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return None
        val = entry["value"].get(_enc(key))
        if val is None:
            return None
        return _to_bytes(val)

    def hgetall(self, name: str) -> dict:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return {}
        return {_to_bytes(k): _to_bytes(v) for k, v in entry["value"].items()}

    def hdel(self, name: str, *keys: str) -> int:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return 0
        count = 0
        for k in keys:
            if _enc(k) in entry["value"]:
                del entry["value"][_enc(k)]
                count += 1
        self._put_entry(_enc(name), entry)
        return count

    def hexists(self, name: str, key: str) -> bool:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return False
        return _enc(key) in entry["value"]

    def hkeys(self, name: str) -> list[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return []
        return [_to_bytes(k) for k in entry["value"].keys()]

    def hvals(self, name: str) -> list[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return []
        return [_to_bytes(v) for v in entry["value"].values()]

    def hlen(self, name: str) -> int:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "hash":
            return 0
        return len(entry["value"])

    def hincrby(self, name: str, key: str, amount: int = 1) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "hash":
            entry = {"type": "hash", "value": {}, "ttl": -1}
        cur = int(entry["value"].get(_enc(key), 0))
        new_val = cur + amount
        entry["value"][_enc(key)] = str(new_val)
        self._put_entry(name, entry)
        return new_val

    # ------------------------------------------------------------------
    # List operations
    # ------------------------------------------------------------------

    def lpush(self, name: str, *values: Any) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "list":
            entry = {"type": "list", "value": [], "ttl": -1}
        for v in values:
            entry["value"].insert(0, _enc(v))
        self._put_entry(name, entry)
        return len(entry["value"])

    def rpush(self, name: str, *values: Any) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "list":
            entry = {"type": "list", "value": [], "ttl": -1}
        for v in values:
            entry["value"].append(_enc(v))
        self._put_entry(name, entry)
        return len(entry["value"])

    def lpop(self, name: str) -> Optional[bytes]:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "list" or not entry["value"]:
            return None
        val = entry["value"].pop(0)
        self._put_entry(name, entry)
        return _to_bytes(val)

    def rpop(self, name: str) -> Optional[bytes]:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "list" or not entry["value"]:
            return None
        val = entry["value"].pop()
        self._put_entry(name, entry)
        return _to_bytes(val)

    def lrange(self, name: str, start: int, end: int) -> list[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "list":
            return []
        lst = entry["value"]
        if end == -1:
            end = len(lst) - 1
        return [_to_bytes(v) for v in lst[start:end + 1]]

    def llen(self, name: str) -> int:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "list":
            return 0
        return len(entry["value"])

    def lindex(self, name: str, index: int) -> Optional[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "list":
            return None
        lst = entry["value"]
        try:
            return _to_bytes(lst[index])
        except IndexError:
            return None

    # ------------------------------------------------------------------
    # Set operations
    # ------------------------------------------------------------------

    def sadd(self, name: str, *values: Any) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "set":
            entry = {"type": "set", "value": [], "ttl": -1}
        members = set(entry["value"])
        count = 0
        for v in values:
            s = _enc(v)
            if s not in members:
                count += 1
                members.add(s)
        entry["value"] = list(members)
        self._put_entry(name, entry)
        return count

    def srem(self, name: str, *values: Any) -> int:
        name = _enc(name)
        entry = self._get_entry(name)
        if entry is None or entry.get("type") != "set":
            return 0
        members = set(entry["value"])
        count = 0
        for v in values:
            s = _enc(v)
            if s in members:
                members.discard(s)
                count += 1
        entry["value"] = list(members)
        self._put_entry(name, entry)
        return count

    def smembers(self, name: str) -> set[bytes]:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "set":
            return set()
        return {_to_bytes(v) for v in entry["value"]}

    def sismember(self, name: str, value: Any) -> bool:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "set":
            return False
        return _enc(value) in entry["value"]

    def scard(self, name: str) -> int:
        entry = self._get_entry(_enc(name))
        if entry is None or entry.get("type") != "set":
            return 0
        return len(entry["value"])

    # ------------------------------------------------------------------
    # Pipeline
    # ------------------------------------------------------------------

    def pipeline(self, transaction: bool = True) -> _MockPipeline:
        return _MockPipeline(self)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        pass

    def __enter__(self) -> "_MockRedis":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


for _name, _fn in list(vars(_MockRedis).items()):
    if callable(_fn) and not _name.startswith("_") and _name not in ("pipeline", "ping", "close"):
        setattr(_MockRedis, _name, _command(_fn))


class _MockAsyncPipeline(_MockPipeline):
    """``redis.asyncio`` pipeline: commands queue synchronously, ``await pipe.execute()`` runs them."""

    async def execute(self) -> list:  # type: ignore[override]
        return _MockPipeline.execute(self)

    async def __aenter__(self) -> "_MockAsyncPipeline":
        return self

    async def __aexit__(self, *args: Any) -> None:
        pass


class _MockAsyncRedis(AsyncAdapter):
    """``redis.asyncio.Redis``: the same fake and data as :class:`_MockRedis`, with coroutine commands."""

    def pipeline(self, transaction: bool = True, shard_hint: Any = None) -> _MockAsyncPipeline:
        return _MockAsyncPipeline(self._inner)

    async def aclose(self, close_connection_pool: Any = None) -> None:
        self._inner.close()


class RedisInterceptor(BasePlugin):
    """Replaces ``redis.Redis`` / ``StrictRedis`` / ``redis.from_url`` (and the same names in
    ``redis.asyncio``) with a storage-backed fake."""

    name = "redis"
    rule_fields = MATCH_FIELDS["redis"]

    @property
    def _defaults(self) -> dict:  # backwards compatibility
        return self.defaults

    def patch(self) -> None:
        import redis

        sm, plugin = self.storage, self

        class Redis(_MockRedis):
            _plugin = plugin

            def __init__(self, host: str = "localhost", port: int = 6379, db: int = 0, **kwargs: Any):
                super().__init__(host=host, port=port, db=db, _storage=sm, **kwargs)

            @classmethod
            def from_url(cls, url: str, **kwargs: Any) -> "Redis":
                from urllib.parse import urlparse

                parsed = urlparse(url)
                path = (parsed.path or "/0").lstrip("/")
                db = int(kwargs.pop("db", path or 0) or 0)
                return cls(host=parsed.hostname or "localhost", port=parsed.port or 6379, db=db, **kwargs)

        self._patches.patch(redis, "Redis", Redis)
        self._patches.patch(redis, "StrictRedis", Redis)
        self._patches.patch(redis, "from_url", Redis.from_url)

        try:
            import redis.asyncio as redis_asyncio
        except ImportError:  # redis < 4.2
            redis_asyncio = None
        if redis_asyncio is not None:
            class AsyncRedis(_MockAsyncRedis):
                def __init__(self, host: str = "localhost", port: int = 6379, db: int = 0, **kwargs: Any):
                    super().__init__(Redis(host=host, port=port, db=db, **kwargs))

                @classmethod
                def from_url(cls, url: str, **kwargs: Any) -> "AsyncRedis":
                    client = cls.__new__(cls)
                    _MockAsyncRedis.__init__(client, Redis.from_url(url, **kwargs))
                    return client

            self._patches.patch(redis_asyncio, "Redis", AsyncRedis)
            self._patches.patch(redis_asyncio, "StrictRedis", AsyncRedis)
            self._patches.patch(redis_asyncio, "from_url", AsyncRedis.from_url)
        _log.info("Redis interceptor activated", extra={"mm_async": redis_asyncio is not None})
