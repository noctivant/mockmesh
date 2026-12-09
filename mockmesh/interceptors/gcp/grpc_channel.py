"""gRPC adapter for the Google Cloud client libraries.

Most ``google-cloud-*`` clients (Pub/Sub, Secret Manager, Firestore …) talk
gRPC, not HTTP. Rather than a second emulator per protocol, MockMesh
*transcodes* each gRPC call into the REST request the same client library
would send over HTTP (using the library's own ``google.api.http`` mapping
from ``transports/rest_base.py``) and hands it to the GCP interceptor. So the
REST emulators, custom handlers, rules, fallback policy and call journal all
apply unchanged::

    PublisherClient().create_topic(name="projects/p/topics/t")
      → gRPC /google.pubsub.v1.Publisher/CreateTopic
      → PUT https://pubsub.googleapis.com/v1/projects/p/topics/t   (pipeline)
      → Topic(name="projects/p/topics/t")

Only channels to ``*.googleapis.com`` are replaced; other gRPC targets (your
own services, a local emulator) are untouched. Sync and ``grpc.aio`` (async
client) channels are covered. Unary calls are supported,
and Pub/Sub's ``StreamingPull`` (``subscriber.subscribe()``) is emulated with
``Pull`` calls; other streaming methods raise ``UNIMPLEMENTED``. Handlers can
be registered by gRPC method too: ``register_handler("gcp",
"google.pubsub.v1.Publisher/CreateTopic", fn)``.
"""
from __future__ import annotations

import inspect
import json
import sys
import threading
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlencode

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.transport import HttpRequest, is_passthrough

if TYPE_CHECKING:
    from mockmesh.interceptors.gcp.plugin import GcpInterceptor

_log = get_logger("interceptors.gcp.grpc")

#: HTTP status → gRPC status code name (https://cloud.google.com/apis/design/errors)
_GRPC_CODES = {
    400: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 403: "PERMISSION_DENIED", 404: "NOT_FOUND",
    409: "ALREADY_EXISTS", 412: "FAILED_PRECONDITION", 416: "OUT_OF_RANGE", 429: "RESOURCE_EXHAUSTED",
    499: "CANCELLED", 500: "INTERNAL", 501: "UNIMPLEMENTED", 503: "UNAVAILABLE", 504: "DEADLINE_EXCEEDED",
}

_http_options_cache: Dict[str, Optional[List[dict]]] = {}


def _grpc_code(body: Any, status: int) -> str:
    """gRPC status name for an HTTP error: the body's ``error.status`` when set (Google APIs send
    ``FAILED_PRECONDITION`` as HTTP 400), otherwise the standard HTTP mapping."""
    error = body.get("error") if isinstance(body, dict) else None
    named = error.get("status") if isinstance(error, dict) else None
    if isinstance(named, str) and named in _GRPC_CODE_NAMES:
        return named
    return _GRPC_CODES.get(status, "UNKNOWN" if status < 500 else "INTERNAL")


_GRPC_CODE_NAMES = frozenset({
    "OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND", "ALREADY_EXISTS",
    "PERMISSION_DENIED", "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE",
    "UNIMPLEMENTED", "INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED",
})


def install(plugin: "GcpInterceptor") -> bool:
    """Replace ``grpc.secure_channel`` / ``insecure_channel`` for Google API targets."""
    try:
        import grpc
    except ImportError:
        return False
    real_secure, real_insecure = grpc.secure_channel, grpc.insecure_channel

    def secure_channel(target: str, credentials: Any = None, options: Any = None, compression: Any = None):
        if not _is_google_api(target):
            return real_secure(target, credentials, options, compression)
        return MockChannel(plugin, target, lambda: real_secure(target, credentials, options, compression))

    def insecure_channel(target: str, options: Any = None, compression: Any = None):
        if not _is_google_api(target):
            return real_insecure(target, options, compression)
        return MockChannel(plugin, target, lambda: real_insecure(target, options, compression))

    plugin._patches.patch(grpc, "secure_channel", secure_channel)
    plugin._patches.patch(grpc, "insecure_channel", insecure_channel)
    _install_aio(plugin)
    return True


def _install_aio(plugin: "GcpInterceptor") -> None:
    """The same for ``grpc.aio`` channels used by the ``*AsyncClient`` classes."""
    try:
        from grpc import aio
    except ImportError:  # pragma: no cover – very old grpcio
        return
    real_secure, real_insecure = aio.secure_channel, aio.insecure_channel

    def secure_channel(target: str, credentials: Any = None, options: Any = None, compression: Any = None,
                       interceptors: Any = None):
        connect = lambda: real_secure(target, credentials, options, compression, interceptors)  # noqa: E731
        return MockAioChannel(plugin, target, connect) if _is_google_api(target) else connect()

    def insecure_channel(target: str, options: Any = None, compression: Any = None, interceptors: Any = None):
        connect = lambda: real_insecure(target, options, compression, interceptors)  # noqa: E731
        return MockAioChannel(plugin, target, connect) if _is_google_api(target) else connect()

    plugin._patches.patch(aio, "secure_channel", secure_channel)
    plugin._patches.patch(aio, "insecure_channel", insecure_channel)


def _is_google_api(target: str) -> bool:
    host = str(target).split("://", 1)[-1].rsplit(":", 1)[0].lower()
    return host == "googleapis.com" or host.endswith(".googleapis.com")


# ---------------------------------------------------------------------------
# Channel
# ---------------------------------------------------------------------------

def _call_base() -> Tuple[type, ...]:
    import grpc

    return grpc.RpcError, grpc.Call, grpc.Future


def _channel_base() -> type:
    import grpc

    return grpc.Channel


class MockChannel(_channel_base()):  # type: ignore[misc]
    """A ``grpc.Channel`` whose unary calls are answered by MockMesh."""

    def __init__(self, plugin: "GcpInterceptor", target: str, connect: Callable[[], Any]) -> None:
        self._plugin = plugin
        self._host = str(target).split("://", 1)[-1].rsplit(":", 1)[0]
        self._connect = connect
        self._real: Any = None

    def real(self) -> Any:
        """The real channel, created only if a call falls through (fallback ``passthrough``)."""
        if self._real is None:
            self._real = self._connect()
        return self._real

    def unary_unary(self, method: str, request_serializer: Any = None, response_deserializer: Any = None,
                    _registered_method: Any = False) -> "_UnaryUnary":
        return _UnaryUnary(self, method, request_serializer, response_deserializer)

    def unary_stream(self, method: str, *args: Any, **kwargs: Any) -> "_Unsupported":
        return _Unsupported(method)

    def stream_unary(self, method: str, *args: Any, **kwargs: Any) -> "_Unsupported":
        return _Unsupported(method)

    def stream_stream(self, method: str, request_serializer: Any = None, response_deserializer: Any = None,
                      _registered_method: Any = False) -> Any:
        if method == _STREAMING_PULL:
            return _StreamingPull(self, response_deserializer)
        return _Unsupported(method)

    def subscribe(self, callback: Any, try_to_connect: bool = False) -> None:
        pass

    def unsubscribe(self, callback: Any) -> None:
        pass

    def close(self) -> None:
        if self._real is not None:
            self._real.close()

    def __enter__(self) -> "MockChannel":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


def _aio_channel_base() -> type:
    from grpc import aio

    return aio.Channel


class MockAioChannel(_aio_channel_base()):  # type: ignore[misc]
    """A ``grpc.aio.Channel`` for async clients; calls take the same path as on :class:`MockChannel`."""

    def __init__(self, plugin: "GcpInterceptor", target: str, connect: Callable[[], Any]) -> None:
        self._sync = MockChannel(plugin, target, connect)
        # google-api-core appends its (logging) interceptors to these private lists
        self._unary_unary_interceptors: List[Any] = []
        self._unary_stream_interceptors: List[Any] = []
        self._stream_unary_interceptors: List[Any] = []
        self._stream_stream_interceptors: List[Any] = []

    def unary_unary(self, method: str, request_serializer: Any = None, response_deserializer: Any = None,
                    _registered_method: Any = False) -> "_AioUnaryUnary":
        return _AioUnaryUnary(self._sync.unary_unary(method, request_serializer, response_deserializer))

    def unary_stream(self, method: str, *args: Any, **kwargs: Any) -> "_AioUnsupported":
        return _AioUnsupported(method)

    def stream_unary(self, method: str, *args: Any, **kwargs: Any) -> "_AioUnsupported":
        return _AioUnsupported(method)

    def stream_stream(self, method: str, *args: Any, **kwargs: Any) -> "_AioUnsupported":
        return _AioUnsupported(method)

    async def close(self, grace: Optional[float] = None) -> None:
        if self._sync._real is not None:
            await self._sync._real.close(grace)

    async def __aenter__(self) -> "MockAioChannel":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    def get_state(self, try_to_connect: bool = False) -> Any:
        import grpc

        return grpc.ChannelConnectivity.READY

    async def wait_for_state_change(self, last_observed_state: Any) -> None:
        return None

    async def channel_ready(self) -> None:
        return None


class _AioUnaryUnary:
    def __init__(self, sync: "_UnaryUnary") -> None:
        self._sync = sync

    def __call__(self, request: Any, *, timeout: Any = None, metadata: Any = None, credentials: Any = None,
                 wait_for_ready: Any = None, compression: Any = None) -> "_AioUnaryCall":
        return _AioUnaryCall(lambda: self._sync._invoke(request, timeout=timeout, metadata=metadata))


class _AioUnaryCall:
    """An awaitable ``grpc.aio.UnaryUnaryCall``."""

    def __init__(self, invoke: Callable[[], Any]) -> None:
        self._invoke = invoke
        self._done = False
        self._response: Any = None
        self._error: Optional[BaseException] = None
        self._callbacks: List[Callable[[Any], None]] = []

    def __await__(self) -> Any:
        return self._run().__await__()

    async def _run(self) -> Any:
        if not self._done:
            try:
                response = self._invoke()
                if inspect.isawaitable(response):  # passthrough to a real grpc.aio channel
                    response = await response
                self._response = response
            except Exception as exc:
                self._error = exc
            self._done = True
            for callback in self._callbacks:
                callback(self)
        if self._error is not None:
            raise self._error
        return self._response

    def done(self) -> bool:
        return self._done

    def cancelled(self) -> bool:
        return False

    def cancel(self) -> bool:
        return False

    def time_remaining(self) -> Optional[float]:
        return None

    def add_done_callback(self, callback: Callable[[Any], None]) -> None:
        if self._done:
            callback(self)
        else:
            self._callbacks.append(callback)

    async def initial_metadata(self) -> tuple:
        return ()

    async def trailing_metadata(self) -> tuple:
        return ()

    async def code(self) -> Any:
        import grpc

        return self._error.code() if isinstance(self._error, RpcError) else grpc.StatusCode.OK

    async def details(self) -> str:
        return self._error.details() if isinstance(self._error, RpcError) else ""

    async def wait_for_connection(self) -> None:
        return None


class _AioUnsupported:
    def __init__(self, method: str) -> None:
        self._method = method

    def __call__(self, *args: Any, **kwargs: Any) -> "_AioFailedCall":
        return _AioFailedCall(RpcError("UNIMPLEMENTED", f"MockMesh does not emulate streaming gRPC method "
                                                        f"{self._method} for async clients"))


class _AioFailedCall:
    def __init__(self, error: "RpcError") -> None:
        self._error = error

    def __await__(self) -> Any:
        return self._raise().__await__()

    async def _raise(self) -> Any:
        raise self._error

    def __aiter__(self) -> "_AioFailedCall":
        return self

    async def __anext__(self) -> Any:
        raise self._error

    async def read(self) -> Any:
        raise self._error

    async def write(self, request: Any) -> None:
        raise self._error

    async def done_writing(self) -> None:
        raise self._error

    async def wait_for_connection(self) -> None:
        raise self._error

    def cancel(self) -> bool:
        return False

    def done(self) -> bool:
        return True


class _UnaryUnary:
    def __init__(self, channel: MockChannel, method: str, serializer: Any, deserializer: Any) -> None:
        self._channel = channel
        self._method = method
        self._serializer = serializer
        self._deserializer = deserializer

    def __call__(self, request: Any, timeout: Any = None, metadata: Any = None, credentials: Any = None,
                 wait_for_ready: Any = None, compression: Any = None) -> Any:
        return self._invoke(request, timeout=timeout, metadata=metadata)

    def with_call(self, request: Any, timeout: Any = None, metadata: Any = None, credentials: Any = None,
                  wait_for_ready: Any = None, compression: Any = None) -> Tuple[Any, "_Done"]:
        response = self._invoke(request, timeout=timeout, metadata=metadata)
        return response, _Done(response)

    def future(self, request: Any, timeout: Any = None, metadata: Any = None, credentials: Any = None,
               wait_for_ready: Any = None, compression: Any = None) -> "_Done":
        try:
            return _Done(self._invoke(request, timeout=timeout, metadata=metadata))
        except Exception as exc:  # the future carries the error, like grpc's own
            return _Done(None, exc)

    def _invoke(self, request: Any, *, timeout: Any, metadata: Any) -> Any:
        service, _, rpc = self._method.strip("/").partition("/")
        http_request = _transcode(self._channel._host, service, rpc, request)
        reply = self._channel._plugin.handle(http_request, grpc_method=self._method)
        if is_passthrough(reply):
            real = self._channel.real().unary_unary(self._method, self._serializer, self._deserializer)
            return real(request, timeout=timeout, metadata=metadata)
        status = getattr(reply, "status", 200) or 200
        body = reply.json() if hasattr(reply, "json") else reply
        if status >= 400:
            raise RpcError(_grpc_code(body, status),
                           _error_message(body, status))
        return _to_response(body, self._deserializer)


_STREAMING_PULL = "/google.pubsub.v1.Subscriber/StreamingPull"


class _StreamingPull:
    """Pub/Sub ``StreamingPull`` (``subscriber.subscribe()``), emulated with ``Pull`` calls."""

    def __init__(self, channel: MockChannel, deserializer: Any) -> None:
        self._channel = channel
        self._deserializer = deserializer

    def __call__(self, request_iterator: Any, timeout: Any = None, metadata: Any = None,
                 credentials: Any = None, wait_for_ready: Any = None, compression: Any = None) -> "_PullStream":
        first = _raw(next(iter(request_iterator)))  # subscription, flow control …
        batch = min(int(getattr(first, "max_outstanding_messages", 0) or 100), 100)
        return _PullStream(self._channel, first.subscription, batch, self._deserializer)


class _PullStream(*_call_base()[1:]):  # type: ignore[misc]
    """The response side of a streaming pull: a ``grpc.Call`` that yields ``StreamingPullResponse``s."""

    _MAX_IDLE_WAIT = 0.25

    def __init__(self, channel: MockChannel, subscription: str, batch: int, deserializer: Any) -> None:
        self._channel = channel
        self._subscription = subscription
        self._batch = batch
        self._deserializer = deserializer
        self._cancelled = threading.Event()
        self._lock = threading.Lock()
        self._callbacks: List[Callable[[], None]] = []
        self._error: Optional[RpcError] = None

    # -- iterator --------------------------------------------------------
    def __iter__(self) -> "_PullStream":
        return self

    def __next__(self) -> Any:
        wait = 0.01
        while not self._cancelled.is_set():
            try:
                response = self._poll()
            except RpcError as exc:
                self._terminate(exc)
                raise
            if response is not None:
                return response
            self._cancelled.wait(wait)  # idle: back off, wake up at once on cancel()
            wait = min(wait * 2, self._MAX_IDLE_WAIT)
        raise self._error or RpcError("CANCELLED", "Locally cancelled by application")

    def _poll(self) -> Any:
        url = f"https://{self._channel._host}/v1/{self._subscription}:pull"
        request = _request("POST", url, json.dumps({"maxMessages": self._batch}))
        reply = self._channel._plugin.handle(request, grpc_method=_STREAMING_PULL, record_when=_delivered)
        if is_passthrough(reply):
            raise RpcError("UNIMPLEMENTED", "fallback_mode='passthrough' is not supported for streaming pull")
        status = getattr(reply, "status", 200) or 200
        body = reply.json() if hasattr(reply, "json") else reply
        if status >= 400:
            raise RpcError(_grpc_code(body, status), _error_message(body, status))
        if not (isinstance(body, dict) and body.get("receivedMessages")):
            return None
        return _to_response({"receivedMessages": body["receivedMessages"]}, self._deserializer)

    # -- grpc.Call / grpc.Future -----------------------------------------
    def _terminate(self, error: RpcError) -> None:
        with self._lock:
            if self._error is not None:
                return
            self._error = error
            callbacks, self._callbacks = self._callbacks, []
        self._cancelled.set()
        if callbacks:  # like grpc, run them on another thread (callers may hold locks)
            threading.Thread(target=lambda: [cb() for cb in callbacks], daemon=True,
                             name="mockmesh-streaming-pull-done").start()

    def cancel(self) -> bool:
        if self._error is not None:
            return False
        self._terminate(RpcError("CANCELLED", "Locally cancelled by application"))
        return True

    def add_callback(self, callback: Callable[[], None]) -> bool:
        with self._lock:
            if self._error is None:
                self._callbacks.append(callback)
                return True
        return False

    def add_done_callback(self, fn: Callable[[Any], None]) -> None:
        if not self.add_callback(lambda: fn(self)):
            fn(self)

    def is_active(self) -> bool:
        return self._error is None

    def done(self) -> bool:
        return self._error is not None

    def running(self) -> bool:
        return self._error is None

    def cancelled(self) -> bool:
        return self._error is not None and self._error.code().name == "CANCELLED"

    def result(self, timeout: Any = None) -> Any:
        self._cancelled.wait(timeout)
        if self._error is not None:
            raise self._error
        return None

    def exception(self, timeout: Any = None) -> Optional[BaseException]:
        self._cancelled.wait(timeout)
        return self._error

    def traceback(self, timeout: Any = None) -> Any:
        return None

    def code(self) -> Any:
        import grpc

        return self._error.code() if self._error is not None else grpc.StatusCode.OK

    def details(self) -> str:
        return self._error.details() if self._error is not None else ""

    def initial_metadata(self) -> tuple:
        return ()

    def trailing_metadata(self) -> tuple:
        return ()

    def time_remaining(self) -> Optional[float]:
        return None


def _delivered(reply: Any) -> bool:
    """Record a streaming-pull poll only when it delivered messages (or failed)."""
    status = getattr(reply, "status", 200) or 200
    if status >= 400 or not hasattr(reply, "json"):
        return True
    body = reply.json()
    return bool(isinstance(body, dict) and body.get("receivedMessages"))


class _Unsupported:
    def __init__(self, method: str) -> None:
        self._method = method

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        raise RpcError("UNIMPLEMENTED", f"MockMesh does not emulate streaming gRPC method {self._method}; "
                                        "use the unary equivalent (e.g. subscriber.pull()) in tests")

    with_call = future = __call__


# ---------------------------------------------------------------------------
# Results and errors
# ---------------------------------------------------------------------------

class RpcError(*_call_base()):  # type: ignore[misc]
    """A failed call, as grpc raises it (google-api-core turns it into ``NotFound`` etc.)."""

    def __init__(self, code: str, details: str) -> None:
        import grpc

        super().__init__(details)
        self._code = getattr(grpc.StatusCode, code, grpc.StatusCode.UNKNOWN)
        self._details = details

    def code(self) -> Any:
        return self._code

    def details(self) -> str:
        return self._details

    def initial_metadata(self) -> tuple:
        return ()

    def trailing_metadata(self) -> tuple:
        return ()

    def is_active(self) -> bool:
        return False

    def time_remaining(self) -> Optional[float]:
        return None

    def cancel(self) -> bool:
        return False

    def cancelled(self) -> bool:
        return False

    def running(self) -> bool:
        return False

    def done(self) -> bool:
        return True

    def add_callback(self, callback: Any) -> bool:
        return False

    def add_done_callback(self, fn: Any) -> None:
        fn(self)

    def result(self, timeout: Any = None) -> Any:
        raise self

    def exception(self, timeout: Any = None) -> Any:
        return self

    def traceback(self, timeout: Any = None) -> Any:
        return None

    def __str__(self) -> str:
        return f"<MockMesh RpcError {self._code.name}: {self._details}>"


class _Done(*_call_base()[1:]):  # type: ignore[misc]
    """A completed call/future (``with_call`` and ``future`` return one)."""

    def __init__(self, response: Any, error: Optional[BaseException] = None) -> None:
        self._response = response
        self._error = error

    def result(self, timeout: Any = None) -> Any:
        if self._error is not None:
            raise self._error
        return self._response

    def exception(self, timeout: Any = None) -> Optional[BaseException]:
        return self._error

    def traceback(self, timeout: Any = None) -> Any:
        return None

    def add_done_callback(self, fn: Any) -> None:
        fn(self)

    def code(self) -> Any:
        import grpc

        return self._error.code() if isinstance(self._error, RpcError) else grpc.StatusCode.OK

    def details(self) -> str:
        return self._error.details() if isinstance(self._error, RpcError) else ""

    def initial_metadata(self) -> tuple:
        return ()

    def trailing_metadata(self) -> tuple:
        return ()

    def is_active(self) -> bool:
        return False

    def time_remaining(self) -> Optional[float]:
        return None

    def cancel(self) -> bool:
        return False

    def cancelled(self) -> bool:
        return False

    def running(self) -> bool:
        return False

    def done(self) -> bool:
        return True

    def add_callback(self, callback: Any) -> bool:
        return False


def _error_message(body: Any, status: int) -> str:
    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict) and err.get("message"):
            return str(err["message"])
        if body.get("message"):
            return str(body["message"])
    return f"HTTP {status}"


# ---------------------------------------------------------------------------
# gRPC ⇄ REST
# ---------------------------------------------------------------------------

def _raw(message: Any) -> Any:
    """The protobuf behind a proto-plus message (or the message itself)."""
    from google.protobuf.message import Message

    if isinstance(message, Message):
        return message
    pb = getattr(type(message), "pb", None)
    return pb(message) if callable(pb) else message


def _to_response(body: Any, deserializer: Any) -> Any:
    if deserializer is None:
        return json.dumps(body).encode() if body is not None else b""
    from google.protobuf import json_format

    pb = _raw(deserializer(b""))
    if isinstance(body, dict) and body:
        try:
            json_format.ParseDict(body, pb, ignore_unknown_fields=True)
        except json_format.ParseError as exc:
            # e.g. a handler returned a field of the wrong type: keep the fields that fit
            _log.warning("Response does not fit the gRPC message – dropping invalid fields",
                         extra={"mm_message": pb.DESCRIPTOR.full_name, "mm_error": str(exc)})
            pb.Clear()
            for key, value in body.items():
                part = type(pb)()
                try:
                    json_format.ParseDict({key: value}, part, ignore_unknown_fields=True)
                except json_format.ParseError:
                    continue
                pb.MergeFrom(part)
    return deserializer(pb.SerializeToString())


def _transcode(host: str, service: str, rpc: str, request: Any) -> HttpRequest:
    """The REST request the client library would send for this gRPC call."""
    from google.protobuf import json_format

    pb = _raw(request)
    options = _http_options(service, rpc)
    if options:
        try:
            from google.api_core import path_template, rest_helpers

            transcoded = path_template.transcode(options, pb)
        except (ImportError, ValueError):
            transcoded = None
        if transcoded is not None:
            body = transcoded.get("body")
            data = json_format.MessageToJson(body, use_integers_for_enums=True) if body is not None else ""
            query = json.loads(json_format.MessageToJson(transcoded["query_params"], use_integers_for_enums=True))
            pairs = rest_helpers.flatten_query_params(query, strict=True)
            url = f"https://{host}{transcoded['uri']}" + (f"?{urlencode(pairs)}" if pairs else "")
            return _request(transcoded["method"].upper(), url, data)
    # No REST mapping known: a POST that still reaches handlers, rules and the generic answer.
    data = json_format.MessageToJson(pb, use_integers_for_enums=True) if hasattr(pb, "DESCRIPTOR") else ""
    return _request("POST", f"https://{host}/$rpc/{service}/{rpc}", data)


def _request(method: str, url: str, data: str) -> HttpRequest:
    headers = {"content-type": "application/json", "x-mockmesh-transport": "grpc"}
    return HttpRequest(method, url, headers, data.encode() if data else b"", client="grpc")


def _http_options(service: str, rpc: str) -> Optional[List[dict]]:
    """``[{"method": "put", "uri": "/v1/{name=projects/*/topics/*}", "body": "*"}]`` for a gRPC method.

    Taken from the generated REST transport of the client library in use
    (``…services.<service>.transports.rest_base``).
    """
    key = f"{service}/{rpc}"
    if key in _http_options_cache:
        return _http_options_cache[key]
    package, _, short = service.rpartition(".")
    version = package.rsplit(".", 1)[-1]
    found: Optional[List[dict]] = None
    candidates = sorted(
        (name for name in list(sys.modules) if name.endswith(".transports.rest_base")),
        key=lambda name: f"_{version}." not in name,  # same API version first
    )
    for name in candidates:
        base = getattr(sys.modules[name], f"_Base{short}RestTransport", None)
        holder = getattr(base, f"_Base{rpc}", None) if base is not None else None
        get = getattr(holder, "_get_http_options", None)
        if callable(get):
            try:
                found = list(get())
            except Exception:  # pragma: no cover – unexpected generator output
                continue
            break
    _http_options_cache[key] = found
    return found
