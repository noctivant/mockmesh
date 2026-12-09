from __future__ import annotations

import inspect
import json
from typing import Any, Iterator


def parse_request_body(request: Any) -> bytes:
    if isinstance(request, dict):
        raw = request.get("body")
    else:
        raw = None
        for attr in ("body", "content", "data"):
            candidate = getattr(request, attr, None)
            if candidate is not None and candidate != b"":
                raw = candidate
                break

    return _to_bytes(raw)


def _to_bytes(raw: Any) -> bytes:
    if raw is None:
        return b""
    if isinstance(raw, (bytes, bytearray)):
        return _decode_chunked(bytes(raw))
    if isinstance(raw, str):
        return raw.encode("utf-8")
    if callable(getattr(raw, "read", None)):
        try:
            if hasattr(raw, "seek"):
                try:
                    raw.seek(0)
                except Exception:
                    pass
            data = raw.read()
            return _decode_chunked(data if isinstance(data, bytes) else str(data).encode())
        except Exception:
            return b""
    if hasattr(raw, "__iter__"):
        try:
            chunks = []
            for chunk in raw:
                chunks.append(chunk if isinstance(chunk, (bytes, bytearray)) else str(chunk).encode())
            return _decode_chunked(b"".join(chunks))
        except Exception:
            return b""
    return b""


def _decode_chunked(data: bytes) -> bytes:
    if not data:
        return data
    first_crlf = data.find(b"\r\n")
    if first_crlf <= 0 or first_crlf > 16:
        return data
    try:
        int(data[:first_crlf], 16)
    except ValueError:
        return data
    out, pos = bytearray(), 0
    while pos < len(data):
        crlf = data.find(b"\r\n", pos)
        if crlf < 0:
            break
        try:
            size = int(data[pos:crlf], 16)
        except ValueError:
            break
        if size == 0:
            break
        start = crlf + 2
        out.extend(data[start: start + size])
        pos = start + size + 2
    return bytes(out) if out else data


def decode_json(raw: bytes) -> dict:
    try:
        return json.loads(raw) if raw else {}
    except Exception:
        return {}


def parse_json_body(request: Any) -> dict:
    return decode_json(parse_request_body(request))


def encode_value_bytes(value: Any) -> bytes:
    """Convert a simple value to bytes (for Redis-like key-value stores)."""
    if isinstance(value, bytes):
        return value
    if value is None:
        return b""
    return str(value).encode()


def encode_response(body: Any) -> bytes:
    if body is None:
        return b""
    if isinstance(body, bytes):
        return body
    if isinstance(body, (dict, list)):
        return json.dumps(body, default=str).encode("utf-8")
    return str(body).encode("utf-8")


def is_generic_fallback(body: Any) -> bool:
    return isinstance(body, dict) and body.get("source") == "generic-fallback"


_AWS_HOSTS = (
    ".amazonaws.com",
    ".aws.amazon.com",
)

_AZURE_HOSTS = (
    ".blob.core.windows.net",
    ".cosmos.azure.com",
    ".documents.azure.com",
    ".database.windows.net",
    ".redis.cache.windows.net",
    ".servicebus.windows.net",
    ".vault.azure.net",
    ".queue.core.windows.net",
    ".table.core.windows.net",
    ".table.cosmos.azure.com",
    ".azconfig.io",
    ".azmk8s.io",
    ".azurecontainerapps.io",
    "management.azure.com",
    "management.core.windows.net",
    "login.microsoftonline.com",
    "login.windows.net",
    "login.live.com",
    "sts.windows.net",
    "169.254.169.254",
)

_GCP_HOSTS = (
    ".googleapis.com",
    "metadata.google.internal",
    "accounts.google.com",
)


def _host(url: str) -> str:
    from urllib.parse import urlparse

    try:
        return (urlparse(url).hostname or "").lower()
    except ValueError:
        return ""


def _host_matches(host: str, patterns: tuple) -> bool:
    for p in patterns:
        if p.startswith("."):
            if host.endswith(p) or host == p[1:]:
                return True
        elif host == p or host.endswith("." + p):
            return True
    return False


def cloud_provider_for_url(url: str) -> str:
    """``"aws"``, ``"azure"``, ``"gcp"`` or ``""`` based on the URL's host name."""
    host = _host(url)
    if not host:
        return ""
    if _host_matches(host, _AZURE_HOSTS):
        return "azure"
    if _host_matches(host, _GCP_HOSTS):
        return "gcp"
    if _host_matches(host, _AWS_HOSTS):
        return "aws"
    return ""


class Done:
    """An already-finished awaitable.

    Returned by methods that are synchronous in one client library and
    ``async`` in another (``conn.close()`` in aiomysql vs psycopg), so both
    ``obj.method()`` and ``await obj.method()`` work.
    """

    def __await__(self) -> Iterator[None]:
        return iter(())

    def __repr__(self) -> str:
        return "None"


DONE = Done()


async def resolved(value: Any) -> Any:
    """A coroutine that returns ``value`` – for objects that ``await obj`` should give back."""
    return value


class AsyncAdapter:
    """An async client made from a sync adapter: its public methods become coroutines.

    Used for ``azure.servicebus.aio`` and ``redis.asyncio``.

    Methods named in ``factories`` stay synchronous (as ``get_queue_sender`` is
    in ``azure.servicebus.aio``) and return wrapped adapters themselves.
    ``async with`` and ``async for`` work.
    """

    def __init__(self, inner: Any, factories: Any = ()) -> None:
        self._inner = inner
        self._factories = frozenset(factories)

    def __getattr__(self, name: str) -> Any:
        if name in ("_inner", "_factories"):  # not set yet (e.g. during unpickling)
            raise AttributeError(name)
        attr = getattr(self._inner, name)
        if name.startswith("_") or not callable(attr) or isinstance(attr, type) \
                or inspect.iscoroutinefunction(attr):
            return attr
        if name in self._factories:
            def factory(*args: Any, **kwargs: Any) -> "AsyncAdapter":
                return AsyncAdapter(attr(*args, **kwargs))
            return factory

        async def method(*args: Any, **kwargs: Any) -> Any:
            return attr(*args, **kwargs)
        method.__name__ = name
        return method

    async def __aenter__(self) -> "AsyncAdapter":
        return self

    async def __aexit__(self, *_: Any) -> None:
        close = getattr(self._inner, "close", None)
        if callable(close):
            close()

    def __aiter__(self) -> Any:
        async def items() -> Any:
            for item in self._inner:
                yield item
        return items()

    def __repr__(self) -> str:
        return f"<async {self._inner!r}>"
