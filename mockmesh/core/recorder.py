"""Observability for every intercepted call.

Each call answered by MockMesh is reported to three sinks:

* **Call journal** – the last ``journal_size`` calls, in memory, for test
  assertions: ``engine.calls.filter(provider="aws", operation="PutObject")``.
* **Log** – one structured line per call in ``<workspace>/logs/mockmesh.log``.
* **OpenTelemetry** – one span per call when ``opentelemetry-api`` is
  installed (``pip install mockmesh[otel]``). Spans go to whatever
  ``TracerProvider`` the application configured (OTLP → Jaeger, Grafana
  Tempo, Honeycomb, Datadog …) and nest under the application's own spans.
  Attributes follow the OpenTelemetry semantic conventions (``rpc.*``,
  ``http.*``, ``db.*``, ``messaging.*``) plus ``mockmesh.provider``,
  ``mockmesh.operation`` and ``mockmesh.source``. Request payloads are only
  attached when ``capture_payloads=True``.
"""
from __future__ import annotations

import collections
import fnmatch
import json
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, Iterator, List, Optional

from mockmesh.core.call import Call
from mockmesh.core.logger import get_logger

_log = get_logger("calls")

__all__ = ["CallRecord", "CallJournal", "Recorder"]


@dataclass(frozen=True)
class CallRecord:
    provider: str
    operation: str
    service: str
    target: str
    source: str
    status: Optional[int]
    error: Optional[str]
    duration_ms: float
    timestamp: float
    params: Any = field(default=None, compare=False, repr=False)
    fields: Dict[str, Any] = field(default_factory=dict, compare=False, repr=False)

    @property
    def ok(self) -> bool:
        return self.error is None and (self.status is None or self.status < 400)

    @classmethod
    def from_call(cls, call: Call) -> "CallRecord":
        return cls(
            provider=call.provider, operation=call.operation, service=call.service,
            target=call.target, source=call.source or "unknown", status=call.status,
            error=None if call.error is None else f"{type(call.error).__name__}: {call.error}",
            duration_ms=round(call.duration_ms, 3), timestamp=call.started,
            params=call.params, fields=dict(call.fields),
        )


class CallJournal:
    """Bounded, thread-safe list of recent calls."""

    def __init__(self, maxlen: int = 1000) -> None:
        self._items: Deque[CallRecord] = collections.deque(maxlen=maxlen)

    def append(self, record: CallRecord) -> None:
        self._items.append(record)

    def clear(self) -> None:
        self._items.clear()

    def __iter__(self) -> Iterator[CallRecord]:
        return iter(list(self._items))

    def __len__(self) -> int:
        return len(self._items)

    def __getitem__(self, index: int) -> CallRecord:
        return list(self._items)[index]

    def __repr__(self) -> str:  # pragma: no cover
        return f"<CallJournal {len(self)} calls>"

    @property
    def last(self) -> Optional[CallRecord]:
        return self._items[-1] if self._items else None

    def filter(self, **criteria: Any) -> List[CallRecord]:
        """Calls whose attributes or rule fields match ``criteria`` – strings may be
        globs, dicts match as subsets::

            engine.calls.filter(provider="aws", operation="Put*")
            engine.calls.filter(source="generic")      # calls nothing configured answered
            engine.calls.filter(operation="PutObject", params={"Bucket": "reports"})
        """
        return [r for r in self if all(_matches(getattr(r, key, r.fields.get(key)), expected)
                                       for key, expected in criteria.items())]

    def count(self, **criteria: Any) -> int:
        return len(self.filter(**criteria))

    def assert_called(self, times: Optional[int] = None, **criteria: Any) -> List[CallRecord]:
        """Assert that a call matching ``criteria`` was made (exactly ``times`` times if given)::

            mockmesh.calls.assert_called(provider="aws", operation="SendMessage", times=1)
        """
        found = self.filter(**criteria)
        if (not found) if times is None else len(found) != times:
            wanted = "at least once" if times is None else f"{times} time(s)"
            recent = "\n".join(f"  {r.provider} {r.operation} {r.target} -> {r.source} {r.status or ''}".rstrip()
                               for r in list(self)[-20:]) or "  (none)"
            raise AssertionError(f"expected a call matching {criteria} {wanted}, found {len(found)}.\n"
                                 f"Recent calls:\n{recent}")
        return found

    def assert_not_called(self, **criteria: Any) -> None:
        self.assert_called(times=0, **criteria)


def _matches(actual: Any, expected: Any) -> bool:
    if isinstance(expected, str) and isinstance(actual, str):
        return fnmatch.fnmatchcase(actual, expected)
    if isinstance(expected, dict) and isinstance(actual, dict):
        return all(k in actual and _matches(actual[k], v) for k, v in expected.items())
    return actual == expected


class Recorder:
    def __init__(self, journal_size: int = 1000, telemetry: Any = None,
                 capture_payloads: bool = False) -> None:
        self.journal = CallJournal(journal_size)
        self.capture_payloads = capture_payloads
        self._otel = _OTel.create(telemetry)

    @property
    def telemetry_enabled(self) -> bool:
        return self._otel is not None

    @contextmanager
    def observe(self, call: Call, *, deferred: bool = False) -> Iterator[Call]:
        """Record ``call`` once it is answered.

        With ``deferred=True`` the span is only created afterwards, so a call whose
        ``record`` flag ends up ``False`` (an idle poll) leaves no trace at all.
        Failed calls are always recorded.
        """
        span_cm = self._otel.span(call, self.capture_payloads) if self._otel and not deferred else None
        span = span_cm.__enter__() if span_cm else None
        t0, wall0 = time.perf_counter(), time.time_ns()
        exc_info: tuple = (None, None, None)
        try:
            yield call
        except BaseException as exc:  # noqa: BLE001 – recorded, then re-raised
            call.error = exc
            exc_info = (type(exc), exc, exc.__traceback__)
            raise
        finally:
            call.duration_ms = (time.perf_counter() - t0) * 1000
            if call.record or call.error is not None:
                self.journal.append(CallRecord.from_call(call))
                _log.info("call", extra={
                    "mm_provider": call.provider, "mm_operation": call.label, "mm_target": call.target,
                    "mm_source": call.source or "unknown", "mm_status": call.status,
                    "mm_duration_ms": round(call.duration_ms, 3),
                    **({"mm_error": repr(call.error)} if call.error is not None else {}),
                })
                if deferred and self._otel is not None:
                    self._otel.emit(call, self.capture_payloads, wall0, time.time_ns())
            if span_cm is not None:
                _OTel.finish(span, call)
                span_cm.__exit__(*exc_info)


# ---------------------------------------------------------------------------
# OpenTelemetry
# ---------------------------------------------------------------------------

_MESSAGING_SYSTEMS = {"kafka": "kafka", "rabbitmq": "rabbitmq", "servicebus": "servicebus",
                      "eventhubs": "eventhubs", "pubsub": "gcp_pubsub", "sqs": "aws_sqs"}
_DB_SYSTEMS = {"mongodb": "mongodb", "redis": "redis", "dynamodb": "dynamodb", "cosmos": "cosmosdb"}
_SQL_DRIVERS = {"psycopg2": "postgresql", "psycopg": "postgresql", "asyncpg": "postgresql",
                "pymysql": "mysql", "mysql.connector": "mysql", "aiomysql": "mysql",
                "sqlite3": "sqlite", "pyodbc": "mssql"}


class _OTel:
    def __init__(self, trace: Any, provider: Any) -> None:
        self._trace = trace
        self._provider = provider
        self._tracer: Any = None
        from opentelemetry.trace import SpanKind, Status, StatusCode

        self._kinds = {"client": SpanKind.CLIENT, "producer": SpanKind.PRODUCER, "consumer": SpanKind.CONSUMER}
        self._Status, self._StatusCode = Status, StatusCode

    @classmethod
    def create(cls, telemetry: Any) -> "Optional[_OTel]":
        if telemetry is False:
            return None
        try:
            from opentelemetry import trace
        except ImportError:
            if telemetry is True:
                _log.warning("telemetry=True but opentelemetry-api is not installed "
                             "(pip install mockmesh[otel]) – spans disabled")
            return None
        provider = telemetry if hasattr(telemetry, "get_tracer") else None
        return cls(trace, provider)

    def _get_tracer(self) -> Any:
        if self._tracer is None:
            from mockmesh import __version__

            if self._provider is not None:
                self._tracer = self._provider.get_tracer("mockmesh", __version__)
            else:  # global provider; a ProxyTracer follows a provider configured later
                self._tracer = self._trace.get_tracer("mockmesh", __version__)
        return self._tracer

    @staticmethod
    def _attributes(call: Call, capture_payloads: bool) -> Dict[str, Any]:
        attrs = {"mockmesh.provider": call.provider, "mockmesh.operation": call.operation}
        if call.service:
            attrs["mockmesh.service"] = call.service
        if call.target:
            attrs["mockmesh.target"] = call.target
        attrs.update(_semantic_attributes(call))
        if capture_payloads and call.params is not None:
            attrs["mockmesh.request"] = _truncate(call.params)
        return attrs

    def span(self, call: Call, capture_payloads: bool) -> Any:
        """A live span (context manager) around the call."""
        return self._get_tracer().start_as_current_span(
            _span_name(call), kind=self._kinds.get(call.kind, self._kinds["client"]),
            attributes=self._attributes(call, capture_payloads),
            record_exception=True, set_status_on_exception=True,
        )

    def emit(self, call: Call, capture_payloads: bool, start_ns: int, end_ns: int) -> None:
        """A span for a call that already finished (see ``Recorder.observe(deferred=True)``)."""
        span = self._get_tracer().start_span(
            _span_name(call), kind=self._kinds.get(call.kind, self._kinds["client"]),
            attributes=self._attributes(call, capture_payloads), start_time=start_ns,
        )
        if call.error is not None:
            span.record_exception(call.error)
            span.set_status(self._Status(self._StatusCode.ERROR, repr(call.error)))
        self.finish(span, call)
        span.end(end_time=end_ns)

    @staticmethod
    def finish(span: Any, call: Call) -> None:
        if span is None or not span.is_recording():
            return
        span.set_attribute("mockmesh.source", call.source or "unknown")
        if call.status is not None:
            key = "http.response.status_code" if "method" in call.fields else "mockmesh.status"
            span.set_attribute(key, call.status)
            if call.status >= 400 and call.error is None:
                from opentelemetry.trace import Status, StatusCode

                span.set_status(Status(StatusCode.ERROR, f"status {call.status}"))


def _span_name(call: Call) -> str:
    f = call.fields
    if call.provider == "aws":
        return call.label
    grpc_method = call.context.get("grpc_method") if isinstance(call.context, dict) else None
    if grpc_method:  # OpenTelemetry RPC convention: "{rpc.service}/{rpc.method}"
        return str(grpc_method).strip("/")
    if "method" in f and "host" in f:
        return f"{f['method']} {f['host']}"
    if call.kind in ("producer", "consumer") and call.target:
        return f"{call.operation} {call.target}"
    if call.target and call.provider in ("sql", "mongodb", "redis"):
        return f"{call.operation} {call.target}"[:120]
    return call.label


def _semantic_attributes(call: Call) -> Dict[str, Any]:
    f, attrs = call.fields, {}
    if call.provider == "aws":
        attrs.update({"rpc.system": "aws-api", "rpc.service": call.service, "rpc.method": call.operation})
    grpc_method = call.context.get("grpc_method") if isinstance(call.context, dict) else None
    if grpc_method:  # a gRPC call answered through its REST form
        service, _, method = str(grpc_method).strip("/").partition("/")
        attrs.update({"rpc.system": "grpc", "rpc.service": service, "rpc.method": method})
        if f.get("host"):
            attrs["server.address"] = f["host"]
    elif "method" in f and "url" in f:
        attrs.update({"http.request.method": f["method"], "url.full": f["url"]})
        if f.get("host"):
            attrs["server.address"] = f["host"]
    system = _MESSAGING_SYSTEMS.get(call.service) or _MESSAGING_SYSTEMS.get(call.provider)
    if system and call.kind in ("producer", "consumer"):
        attrs.update({"messaging.system": system, "messaging.operation.name": call.operation,
                      "messaging.operation.type": "send" if call.kind == "producer" else "receive"})
        if call.target:
            attrs["messaging.destination.name"] = call.target
    db = _DB_SYSTEMS.get(call.provider) or _DB_SYSTEMS.get(call.service)
    if call.provider == "sql":
        db = _SQL_DRIVERS.get(str(f.get("driver", "")), "other_sql")
    if db:
        attrs.update({"db.system": db, "db.system.name": db, "db.operation.name": str(f.get("operation", call.operation))})
        if f.get("database") not in (None, ""):
            attrs["db.namespace"] = str(f["database"])
        if f.get("collection"):
            attrs["db.collection.name"] = str(f["collection"])
    return attrs


def _truncate(value: Any, limit: int = 4096) -> str:
    try:
        text = json.dumps(value, default=lambda o: f"<{type(o).__name__}>")
    except (TypeError, ValueError):
        text = repr(value)
    return text if len(text) <= limit else text[:limit] + "…"
