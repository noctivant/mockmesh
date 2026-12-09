"""One HTTP interception layer for every HTTP client library.

Instead of patching each SDK, MockMesh hooks the few libraries all Python
HTTP traffic goes through, and turns every request into one
:class:`HttpRequest`:

=================  ==============================================  =====================
hook               covers                                          native response
=================  ==============================================  =====================
urllib3            requests, the Azure SDK, google-auth, urllib3   ``urllib3.HTTPResponse``
httpx              ``httpx.Client`` and ``httpx.AsyncClient``      ``httpx.Response``
aiohttp            ``aiohttp.ClientSession``, async Azure SDK      ``aiohttp.ClientResponse``
                   clients (``azure.*.aio``), azure-identity aio
http.client        ``urllib.request``, ``http.client``, httplib2   ``http.client.HTTPResponse``
=================  ==============================================  =====================

(boto3 is answered earlier, at the SDK level, by the AWS interceptor;
its urllib3 traffic is never touched here.)

Providers register *routes* – a matcher plus a handler returning a
:class:`~mockmesh.core.call.Reply` – and the ``http`` provider registers the
fallback. A request no route and no fallback claims goes to the network.
The hooks are installed while at least one route or fallback is registered.

A handler may return :data:`PASSTHROUGH` (send the request for real) or a
``Passthrough(on_response=…)`` – the real response is then also given to
``on_response(status, headers, body)`` (used to record responses as rules).
"""
from __future__ import annotations

import contextvars
import http.client
import io
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from mockmesh.core.call import Headers, Reply
from mockmesh.core.logger import get_logger
from mockmesh.plugins.base import Patcher

_log = get_logger("interceptors.transport")

__all__ = ["HttpRequest", "PASSTHROUGH", "Passthrough", "is_passthrough", "transport", "Route"]

ResponseSink = Callable[[int, Dict[str, str], bytes], None]


class Passthrough:
    """Send the request to the real network; ``on_response`` also receives the real response."""

    def __init__(self, on_response: Optional[ResponseSink] = None) -> None:
        self.on_response = on_response

    def __repr__(self) -> str:  # pragma: no cover
        return "PASSTHROUGH" if self.on_response is None else "Passthrough(recording)"


_Passthrough = Passthrough  # the pre-0.2 name

#: Returned by a route handler to send the request to the real network.
PASSTHROUGH: Any = Passthrough()


def is_passthrough(value: Any) -> bool:
    return isinstance(value, Passthrough)


def _deliver(result: Passthrough, status: int, headers: Any, body: bytes) -> None:
    """Give a real response to the recorder; recording must never break the call."""
    try:
        result.on_response(int(status), {str(k): str(v) for k, v in dict(headers).items()}, body)  # type: ignore[misc]
    except Exception:  # noqa: BLE001
        _log.warning("Recording the response failed", exc_info=True)


def _identity(headers: Any) -> Any:
    """Ask for an uncompressed body, so the recorded bytes are the content."""
    out = dict(headers or {})
    for key in [k for k in out if str(k).lower() == "accept-encoding"]:
        del out[key]
    out["Accept-Encoding"] = "identity"
    return out


@dataclass
class HttpRequest:
    """A library-neutral HTTP request."""

    method: str
    url: str
    headers: Headers = field(default_factory=Headers)
    body: bytes = b""
    client: str = ""  # "urllib3" | "httpx" | "aiohttp" | "http.client"

    # Attribute aliases used by emulators written against ``requests`` objects.
    @property
    def content(self) -> bytes:
        return self.body

    @property
    def data(self) -> bytes:
        return self.body

    @property
    def host(self) -> str:
        return (urlsplit(self.url).hostname or "").lower()

    @property
    def path(self) -> str:
        return urlsplit(self.url).path

    @property
    def query(self) -> Dict[str, List[str]]:
        return parse_qs(urlsplit(self.url).query, keep_blank_values=True)

    def json(self) -> Any:
        import json

        return json.loads(self.body) if self.body else None


Matcher = Callable[[HttpRequest], bool]
Handler = Callable[[HttpRequest], Any]


@dataclass
class Route:
    matcher: Matcher
    handler: Handler


# A request being sent for real must not be intercepted again by a lower layer.
_bypass: "contextvars.ContextVar[bool]" = contextvars.ContextVar("mockmesh_http_bypass", default=False)


@contextmanager
def _real_network() -> Iterator[None]:
    token = _bypass.set(True)
    try:
        yield
    finally:
        _bypass.reset(token)


class HttpTransport:
    def __init__(self) -> None:
        self.routes: Dict[str, Route] = {}
        self.fallback: Optional[Handler] = None
        self._users = 0
        self._lock = threading.RLock()
        self._patcher = Patcher()
        self.installed: List[str] = []

    # -- registration ----------------------------------------------------

    def add_route(self, name: str, matcher: Matcher, handler: Handler) -> None:
        with self._lock:
            if name not in self.routes:
                self._acquire()
            self.routes[name] = Route(matcher, handler)

    def remove_route(self, name: str) -> None:
        with self._lock:
            if self.routes.pop(name, None) is not None:
                self._release()

    def set_fallback(self, handler: Optional[Handler]) -> None:
        with self._lock:
            if handler is not None and self.fallback is None:
                self._acquire()
            elif handler is None and self.fallback is not None:
                self._release()
            self.fallback = handler

    def _acquire(self) -> None:
        self._users += 1
        if self._users == 1:
            self.installed = [name for name, install in _HOOKS if install(self._patcher)]
            _log.debug("HTTP hooks installed", extra={"mm_hooks": self.installed})

    def _release(self) -> None:
        self._users = max(0, self._users - 1)
        if self._users == 0:
            self._patcher.restore_all()
            self.installed = []
            _log.debug("HTTP hooks removed")

    # -- dispatch --------------------------------------------------------

    def dispatch(self, request: HttpRequest) -> Any:
        """A :class:`Reply` for ``request``, or :data:`PASSTHROUGH`."""
        for route in list(self.routes.values()):
            if route.matcher(request):
                return route.handler(request)
        if self.fallback is not None:
            return self.fallback(request)
        return PASSTHROUGH


#: The process-wide HTTP router.
transport = HttpTransport()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _read_body(body: Any) -> Tuple[bytes, Any]:
    """``(bytes, replacement)`` – the replacement is passed on if the body had to be consumed."""
    if body is None:
        return b"", None
    if isinstance(body, (bytes, bytearray, memoryview)):
        return bytes(body), body
    if isinstance(body, str):
        return body.encode("utf-8"), body
    read = getattr(body, "read", None)
    if callable(read):
        pos = None
        try:
            pos = body.tell()
        except Exception:
            pass
        data = read()
        data = data.encode("utf-8") if isinstance(data, str) else (data or b"")
        if pos is not None:
            try:
                body.seek(pos)
                return data, body
            except Exception:
                pass
        return data, data
    try:
        chunks = [c.encode("utf-8") if isinstance(c, str) else bytes(c) for c in body]
    except TypeError:
        return b"", body
    data = b"".join(chunks)
    return data, data


def _wire_parts(reply: Reply, method: str) -> Tuple[int, str, Headers, bytes]:
    data = reply.content
    headers = reply.header_map()
    if method.upper() == "HEAD":
        data = b""
        headers.setdefault("Content-Length", "0")
    else:
        headers["Content-Length"] = str(len(data))
    headers.pop("Transfer-Encoding", None)
    status = int(reply.status)
    return status, http.client.responses.get(status, ""), headers, data


def _handle(request: HttpRequest) -> Any:
    result = transport.dispatch(request)
    if isinstance(result, Passthrough):
        return result
    return Reply.coerce(result)


# ---------------------------------------------------------------------------
# urllib3 (requests, Azure SDK, google-auth …)
# ---------------------------------------------------------------------------

def _install_urllib3(patcher: Patcher) -> bool:
    try:
        import urllib3
        from urllib3.connectionpool import HTTPConnectionPool
    except ImportError:
        return False
    original = HTTPConnectionPool.urlopen

    def urlopen(pool: Any, method: str, url: str, body: Any = None, headers: Any = None,
                *args: Any, **kwargs: Any) -> Any:
        if _bypass.get() or type(pool).__module__.startswith("botocore"):
            return original(pool, method, url, body, headers, *args, **kwargs)
        data, replacement = _read_body(body)
        request = HttpRequest(method.upper(), _pool_url(pool, url), Headers(headers or {}), data, "urllib3")
        result = _handle(request)
        if isinstance(result, Passthrough):
            if result.on_response is None:
                with _real_network():
                    return original(pool, method, url, replacement, headers, *args, **kwargs)
            with _real_network():
                real = original(pool, method, url, replacement, _identity(headers), *args,
                                **{**kwargs, "preload_content": False})
            payload = real.read(decode_content=True)
            hdrs = Headers(real.headers.items())
            _deliver(result, real.status, hdrs, payload)
            hdrs.pop("Content-Encoding", None)
            hdrs.pop("Transfer-Encoding", None)
            if method.upper() != "HEAD":
                hdrs["Content-Length"] = str(len(payload))
            return urllib3.HTTPResponse(
                body=io.BytesIO(payload), headers=dict(hdrs.items()), status=real.status, reason=real.reason,
                preload_content=kwargs.get("preload_content", True),
                decode_content=kwargs.get("decode_content", True),
                enforce_content_length=False, request_method=method, request_url=request.url,
            )
        status, reason, hdrs, payload = _wire_parts(result, method)
        return urllib3.HTTPResponse(
            body=io.BytesIO(payload), headers=dict(hdrs.items()), status=status, reason=reason,
            preload_content=kwargs.get("preload_content", True),
            decode_content=kwargs.get("decode_content", True),
            enforce_content_length=False, request_method=method, request_url=request.url,
        )

    patcher.patch(HTTPConnectionPool, "urlopen", urlopen)
    return True


def _pool_url(pool: Any, url: str) -> str:
    if url.startswith(("http://", "https://")):
        return url
    scheme = getattr(pool, "scheme", "http") or "http"
    host = getattr(pool, "host", "") or ""
    port = getattr(pool, "port", None)
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    default = 443 if scheme == "https" else 80
    netloc = host if port in (None, default) else f"{host}:{port}"
    return f"{scheme}://{netloc}{url if url.startswith('/') else '/' + url}"


# ---------------------------------------------------------------------------
# httpx (sync and async)
# ---------------------------------------------------------------------------

def _install_httpx(patcher: Patcher) -> bool:
    try:
        import httpx
    except ImportError:
        return False
    sync_original = httpx.HTTPTransport.handle_request
    async_original = httpx.AsyncHTTPTransport.handle_async_request

    def to_request(req: Any, body: bytes) -> HttpRequest:
        return HttpRequest(req.method.upper(), str(req.url), Headers(req.headers.items()), body, "httpx")

    def to_response(reply: Reply, req: Any) -> Any:
        status, _, hdrs, payload = _wire_parts(reply, req.method)
        return httpx.Response(status_code=status, headers=list(hdrs.items()), content=payload, request=req)

    def recorded(result: Passthrough, real: Any, payload: bytes, request: Any) -> Any:
        hdrs = Headers(real.headers.items())
        _deliver(result, real.status_code, hdrs, payload)
        for name in ("Content-Encoding", "Transfer-Encoding") if request.method == "HEAD" else \
                ("Content-Encoding", "Transfer-Encoding", "Content-Length"):
            hdrs.pop(name, None)
        return httpx.Response(status_code=real.status_code, headers=list(hdrs.items()), content=payload,
                              request=request)

    def handle_request(self: Any, request: Any) -> Any:
        if _bypass.get():
            return sync_original(self, request)
        result = _handle(to_request(request, request.read()))
        if isinstance(result, Passthrough):
            if result.on_response is not None:
                request.headers["Accept-Encoding"] = "identity"
            with _real_network():
                real = sync_original(self, request)
            if result.on_response is None:
                return real
            return recorded(result, real, real.read(), request)
        return to_response(result, request)

    async def handle_async_request(self: Any, request: Any) -> Any:
        if _bypass.get():
            return await async_original(self, request)
        result = _handle(to_request(request, await request.aread()))
        if isinstance(result, Passthrough):
            if result.on_response is not None:
                request.headers["Accept-Encoding"] = "identity"
            token = _bypass.set(True)
            try:
                real = await async_original(self, request)
            finally:
                _bypass.reset(token)
            if result.on_response is None:
                return real
            return recorded(result, real, await real.aread(), request)
        return to_response(result, request)

    patcher.patch(httpx.HTTPTransport, "handle_request", handle_request)
    patcher.patch(httpx.AsyncHTTPTransport, "handle_async_request", handle_async_request)
    return True


# ---------------------------------------------------------------------------
# aiohttp (ClientSession, the async Azure SDK clients …)
# ---------------------------------------------------------------------------

def _install_aiohttp(patcher: Patcher) -> bool:
    try:
        import aiohttp
    except ImportError:
        return False
    original = aiohttp.ClientSession._request

    async def _request(session: Any, method: str, str_or_url: Any, **kwargs: Any) -> Any:
        if _bypass.get():
            return await original(session, method, str_or_url, **kwargs)
        url = _aiohttp_url(session, str_or_url, kwargs.get("params"))
        headers = Headers(dict(getattr(session, "headers", None) or {}))
        for key, value in (dict(kwargs.get("headers") or {})).items():
            headers[str(key)] = value
        body, content_type, replacement = await _aiohttp_body(kwargs.get("data"), kwargs.get("json"))
        if content_type and "Content-Type" not in headers:
            headers["Content-Type"] = content_type
        result = _handle(HttpRequest(method.upper(), str(url), headers, body, "aiohttp"))
        if isinstance(result, Passthrough):
            if replacement is not None:  # a stream we consumed is sent as the bytes it held
                kwargs["data"] = replacement
            if result.on_response is not None:
                kwargs["headers"] = _identity(kwargs.get("headers"))
            token = _bypass.set(True)
            try:
                real = await original(session, method, str_or_url, **kwargs)
            finally:
                _bypass.reset(token)
            if result.on_response is not None:
                _deliver(result, real.status, real.headers, await real.read())  # read() caches the body
            return real
        response = _aiohttp_response(session, method.upper(), url, headers, result)
        check = kwargs.get("raise_for_status", getattr(session, "_raise_for_status", False))
        if callable(check):
            await check(response)
        elif check:
            response.raise_for_status()
        return response

    patcher.patch(aiohttp.ClientSession, "_request", _request)
    return True


def _aiohttp_url(session: Any, str_or_url: Any, params: Any) -> Any:
    from yarl import URL

    url = str_or_url if isinstance(str_or_url, URL) else URL(str(str_or_url))
    base = getattr(session, "_base_url", None)
    if base is not None and not url.is_absolute():
        url = base.join(url)
    if params:
        url = url.extend_query(params) if hasattr(url, "extend_query") else url.update_query(params)
    return url


class _Collector:
    """Receives what an ``aiohttp`` payload writes."""

    def __init__(self) -> None:
        self.data = bytearray()

    async def write(self, chunk: bytes) -> None:
        self.data.extend(chunk)

    async def write_eof(self, chunk: bytes = b"") -> None:
        self.data.extend(chunk)

    async def drain(self) -> None:
        pass


async def _aiohttp_body(data: Any, json_body: Any) -> Tuple[bytes, Optional[str], Optional[bytes]]:
    """``(bytes, implied content type, replacement for a consumed stream)``."""
    import json as _json
    from urllib.parse import urlencode

    if json_body is not None:
        return _json.dumps(json_body).encode("utf-8"), "application/json", None
    if data is None:
        return b"", None, None
    if isinstance(data, (bytes, bytearray, memoryview)):
        return bytes(data), None, None
    if isinstance(data, str):
        return data.encode("utf-8"), "text/plain; charset=utf-8", None
    if isinstance(data, dict) or (isinstance(data, (list, tuple)) and all(isinstance(i, tuple) for i in data)):
        return urlencode(list(data.items()) if isinstance(data, dict) else data).encode(), \
            "application/x-www-form-urlencoded", None
    payload = data() if callable(data) and type(data).__name__ == "FormData" else data
    if hasattr(payload, "write") and hasattr(payload, "content_type"):  # aiohttp.payload.Payload
        collector = _Collector()
        await payload.write(collector)
        return bytes(collector.data), payload.content_type, bytes(collector.data)
    if hasattr(data, "__aiter__"):
        chunks = [c.encode("utf-8") if isinstance(c, str) else bytes(c) async for c in data]
        joined = b"".join(chunks)
        return joined, None, joined
    read = getattr(data, "read", None)
    if callable(read):
        chunk = read()
        if hasattr(chunk, "__await__"):
            chunk = await chunk
        chunk = chunk.encode("utf-8") if isinstance(chunk, str) else bytes(chunk or b"")
        return chunk, None, chunk
    raw, replacement = _read_body(data)
    return raw, None, raw if replacement is not data else None


class _NoWriter:
    output_size = 0


def _aiohttp_response(session: Any, method: str, url: Any, request_headers: Headers, reply: Reply) -> Any:
    import asyncio
    import inspect

    from aiohttp.client_proto import ResponseHandler
    from aiohttp.client_reqrep import ClientResponse, RequestInfo
    from aiohttp.helpers import TimerNoop
    from aiohttp.streams import StreamReader
    from multidict import CIMultiDict, CIMultiDictProxy

    status, reason, hdrs, payload = _wire_parts(reply, method)
    loop = asyncio.get_running_loop()
    info_params = inspect.signature(RequestInfo).parameters
    info = RequestInfo(url, method, CIMultiDictProxy(CIMultiDict(request_headers.items())),
                       *([url] if "real_url" in info_params else []))
    options = {"writer": None, "continue100": None, "timer": TimerNoop(), "request_info": info, "traces": [],
               "loop": loop, "session": session, "stream_writer": _NoWriter()}
    accepted = inspect.signature(ClientResponse.__init__).parameters
    response = ClientResponse(method, url, **{k: v for k, v in options.items() if k in accepted})
    response.status = status
    response.reason = reason
    response._headers = CIMultiDictProxy(CIMultiDict(hdrs.items()))
    response._raw_headers = tuple((k.encode("latin-1"), str(v).encode("latin-1")) for k, v in hdrs.items())
    stream = StreamReader(ResponseHandler(loop=loop), limit=2 ** 16, loop=loop)
    if payload:
        stream.feed_data(payload)
    stream.feed_eof()
    response.content = stream
    return response


# ---------------------------------------------------------------------------
# http.client (urllib.request, httplib2 …)
# ---------------------------------------------------------------------------

class _ReplyBuffer(io.BytesIO):
    def flush(self) -> None:  # may run after the GC already closed the buffer
        if not self.closed:
            super().flush()


class _ReplySocket:
    def __init__(self, raw: bytes) -> None:
        self._file = _ReplyBuffer(raw)

    def makefile(self, *args: Any, **kwargs: Any) -> io.BytesIO:
        return self._file

    def close(self) -> None:
        pass


def _install_http_client(patcher: Patcher) -> bool:
    connection = http.client.HTTPConnection
    original_request = connection.request
    original_getresponse = connection.getresponse

    def request(conn: Any, method: str, url: str, body: Any = None, headers: Any = None,
                *, encode_chunked: bool = False) -> None:
        headers = headers if headers is not None else {}
        conn.__dict__.pop("_mockmesh_reply", None)
        if _bypass.get() or type(conn).__module__.startswith(("urllib3", "botocore")):
            return original_request(conn, method, url, body, headers, encode_chunked=encode_chunked)
        data, replacement = _read_body(body)
        req = HttpRequest(method.upper(), _connection_url(conn, url), Headers(headers), data, "http.client")
        result = _handle(req)
        if isinstance(result, Passthrough):
            conn._mockmesh_passthrough = (method, req.url, result)
            if result.on_response is not None:
                headers = _identity(headers)
            return original_request(conn, method, url, replacement, headers, encode_chunked=encode_chunked)
        conn._mockmesh_reply = (method, req.url, result)

    def getresponse(conn: Any) -> Any:
        pending = conn.__dict__.pop("_mockmesh_reply", None)
        if pending is None:
            passthrough = conn.__dict__.pop("_mockmesh_passthrough", None)
            if passthrough is None:
                return original_getresponse(conn)
            with _real_network():
                real = original_getresponse(conn)
            method, url, result = passthrough
            if result.on_response is None:
                return real
            payload = real.read()
            hdrs = Headers(real.getheaders())
            _deliver(result, real.status, hdrs, payload)
            for name in ("Content-Encoding", "Transfer-Encoding"):
                hdrs.pop(name, None)
            if method.upper() != "HEAD":
                hdrs["Content-Length"] = str(len(payload))
            return _reply_response(method, url, real.status, real.reason, hdrs, payload)
        method, url, reply = pending
        status, reason, hdrs, payload = _wire_parts(reply, method)
        return _reply_response(method, url, status, reason, hdrs, payload)

    patcher.patch(connection, "request", request)
    patcher.patch(connection, "getresponse", getresponse)
    return True


def _reply_response(method: str, url: str, status: int, reason: str, hdrs: Headers, payload: bytes) -> Any:
    head = f"HTTP/1.1 {status} {reason}\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items())
    response = http.client.HTTPResponse(_ReplySocket(head.encode("latin-1") + b"\r\n" + payload),
                                        method=method, url=url)
    response.begin()
    return response


def _connection_url(conn: Any, url: str) -> str:
    if url.startswith(("http://", "https://")):
        return url
    https = isinstance(conn, http.client.HTTPSConnection)
    host = getattr(conn, "_tunnel_host", None) or conn.host
    port = getattr(conn, "_tunnel_port", None) or conn.port
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    default = 443 if https else 80
    netloc = host if port in (None, default) else f"{host}:{port}"
    return f"{'https' if https else 'http'}://{netloc}{url}"


_HOOKS: Tuple[Tuple[str, Callable[[Patcher], bool]], ...] = (
    ("urllib3", _install_urllib3),
    ("httpx", _install_httpx),
    ("aiohttp", _install_aiohttp),
    ("http.client", _install_http_client),
)
