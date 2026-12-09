"""The two value types every interceptor speaks.

* :class:`Call` – what the application asked for (``provider``, ``operation``,
  the fields rules match on, the parsed parameters) plus, once answered, who
  answered it (``source``) and how (``status``, ``error``, ``duration_ms``).
* :class:`Reply` – a protocol-neutral answer (``status``, ``headers``,
  ``body``) that adapters convert into the client library's native response.
"""
from __future__ import annotations

import contextvars
import json
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, Mapping, MutableMapping, Optional, Tuple

__all__ = ["Call", "Reply", "Headers", "current_call", "annotate"]


@dataclass
class Call:
    provider: str
    operation: str
    service: str = ""
    target: str = ""
    fields: Dict[str, Any] = field(default_factory=dict)
    params: Any = None
    aliases: Tuple[str, ...] = ()
    context: Dict[str, Any] = field(default_factory=dict)
    kind: str = "client"  # client | producer | consumer (used for tracing)

    # -- outcome, filled in while the call is answered ---------------------
    source: str = ""
    status: Optional[int] = None
    error: Optional[BaseException] = None
    started: float = field(default_factory=time.time)
    duration_ms: float = 0.0
    #: ``False`` keeps the call out of the journal, logs and traces (e.g. an idle poll).
    record: bool = True
    strict: bool = False  # strict mode is on for this call's provider (set by the pipeline)

    @property
    def names(self) -> Tuple[str, ...]:
        """Every name a custom handler may be registered under."""
        return tuple(n for n in (self.operation, *self.aliases) if n)

    @property
    def label(self) -> str:
        """Short human readable name, e.g. ``s3.GetObject`` or ``GET api.example.com``."""
        if self.service and not self.operation.startswith(f"{self.service}."):
            return f"{self.service}.{self.operation}"
        return self.operation


_current: "contextvars.ContextVar[Optional[Call]]" = contextvars.ContextVar("mockmesh_call", default=None)


def current_call() -> Optional[Call]:
    """The call being answered on this thread/task, if any."""
    return _current.get()


def is_strict() -> bool:
    """Whether the call being answered runs in strict mode – for emulators that
    answer missing data leniently otherwise."""
    call = _current.get()
    return bool(call is not None and call.strict)


def annotate(source: Optional[str] = None, status: Optional[int] = None, **fields: Any) -> None:
    """Let an emulator report *how* it answered the current call (``"state"``, ``"default"`` …)."""
    call = _current.get()
    if call is None:
        return
    if source is not None:
        call.source = source
    if status is not None:
        call.status = int(status)
    call.fields.update({k: v for k, v in fields.items() if v is not None})


class Headers(MutableMapping):
    """Case-insensitive header mapping that preserves the original spelling."""

    def __init__(self, data: Optional[Mapping[str, Any]] = None, **kwargs: Any) -> None:
        self._store: Dict[str, Tuple[str, str]] = {}
        for source in (data or {}, kwargs):
            items = source.items() if hasattr(source, "items") else source
            for k, v in items:
                self[k] = v

    def __setitem__(self, key: str, value: Any) -> None:
        if isinstance(key, bytes):
            key = key.decode("latin-1")
        if isinstance(value, bytes):
            value = value.decode("latin-1")
        self._store[key.lower()] = (key, str(value))

    def __getitem__(self, key: str) -> str:
        return self._store[key.lower()][1]

    def __delitem__(self, key: str) -> None:
        del self._store[key.lower()]

    def __iter__(self) -> Iterator[str]:
        return (k for k, _ in self._store.values())

    def __len__(self) -> int:
        return len(self._store)

    def __repr__(self) -> str:  # pragma: no cover
        return repr(dict(self.items()))

    def copy(self) -> "Headers":
        return Headers(self)


def encode_body(body: Any) -> Tuple[bytes, Optional[str]]:
    """Bytes for a configured body plus the content type it implies."""
    if body is None:
        return b"", None
    if isinstance(body, (bytes, bytearray, memoryview)):
        return bytes(body), None
    if isinstance(body, (dict, list)):
        return json.dumps(body, default=str).encode("utf-8"), "application/json"
    return str(body).encode("utf-8"), None


@dataclass
class Reply:
    """A protocol-neutral response."""

    status: int = 200
    headers: Dict[str, Any] = field(default_factory=dict)
    body: Any = None

    @property
    def content(self) -> bytes:
        """The body encoded as bytes (dicts/lists as JSON)."""
        return encode_body(self.body)[0]

    def header_map(self) -> Headers:
        """Headers including ``Content-Type`` implied by the body."""
        headers = Headers(self.headers)
        content_type = encode_body(self.body)[1]
        if content_type and "Content-Type" not in headers:
            headers["Content-Type"] = content_type
        return headers

    def json(self) -> Any:
        if isinstance(self.body, (dict, list)):
            return self.body
        raw = self.content
        return json.loads(raw) if raw else None

    @classmethod
    def coerce(cls, result: Any) -> "Reply":
        """Turn anything a custom handler may return into a :class:`Reply`.

        Accepted: a ``Reply``/``MockResponse``; ``(status, body)`` or
        ``(status, body, headers)``; a response object from ``requests``,
        ``httpx``, ``urllib3`` or ``urllib``; otherwise the value is the body.
        """
        if isinstance(result, Reply):
            return result
        if isinstance(result, tuple) and result and isinstance(result[0], int) and not isinstance(result[0], bool):
            body = result[1] if len(result) > 1 else None
            headers = result[2] if len(result) > 2 else {}
            return cls(int(result[0]), dict(headers or {}), body)
        status = getattr(result, "status_code", None)
        if status is None and not isinstance(result, (dict, list, str, bytes)):
            status = getattr(result, "status", None)
        if isinstance(status, int) and hasattr(result, "headers"):
            return cls(status, dict(result.headers or {}), _native_content(result))
        return cls(200, {}, result)


def _native_content(resp: Any) -> bytes:
    for attr in ("content", "data", "_body"):
        value = getattr(resp, attr, None)
        if callable(value):
            try:
                value = value()
            except TypeError:
                continue
        if isinstance(value, (bytes, bytearray)):
            return bytes(value)
    read = getattr(resp, "read", None)
    if callable(read):
        data = read()
        return data if isinstance(data, bytes) else str(data).encode()
    return b""
