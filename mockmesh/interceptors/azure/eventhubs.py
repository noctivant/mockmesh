"""Azure Event Hubs – producers and consumers, emulated in-process.

``EventHubProducerClient`` / ``EventHubConsumerClient`` (constructors and
``from_connection_string``, sync and ``azure.eventhub.aio``) return adapters;
Event Hubs speaks AMQP, so there is no HTTP to intercept.

Events are an append-only log per hub and partition (``nosql/…/eh_<hub>``).
Every consumer group reads every event; its position is kept in the
workspace, so a later ``receive`` continues where the last one stopped.
Sends and receives go through the shared pipeline (handlers
``"eventhubs.send"`` / ``"eventhubs.receive:<hub>"``, rules
``{"service": "eventhubs", "operation": …, "entity": <hub>}``).

Differences from the real service, all chosen so tests don't hang:

* ``receive`` / ``receive_batch`` deliver what is there and then **return**
  (the real client blocks until ``close()``); with ``max_wait_time`` the
  callback is first called once per partition with ``None`` / ``[]``, as the
  real client does when it is idle;
* without ``starting_position`` a consumer group starts at its saved position,
  or at the beginning (the real default is ``"@latest"``).
"""
from __future__ import annotations

import base64
import inspect
import json
import threading
import uuid
import zlib
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from mockmesh.interceptors.azure.utils import _JSON_HDR, _CtxMixin, _enc, _get_body, amqp_call
from mockmesh.interceptors.common import DONE, Done
from mockmesh.interceptors.responses import FakeAzureResponse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

PARTITION_IDS: Tuple[str, ...] = ("0", "1")
_POSITIONS = "eh__positions"
_lock = threading.Lock()


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------

class _EventBody(str):
    """The event body as text that also iterates as one ``bytes`` chunk.

    Real ``EventData.body`` yields bytes chunks (``b"".join(event.body)``);
    the 0.1.0 fake exposed a ``str``. Both uses keep working.
    """

    def __new__(cls, data: bytes) -> "_EventBody":
        obj = super().__new__(cls, data.decode("utf-8", errors="replace"))
        obj._data = data
        return obj

    def __iter__(self) -> Iterator[bytes]:  # type: ignore[override]
        yield self._data


class _MockEventData:
    """Behaves like a received ``azure.eventhub.EventData``."""

    def __init__(self, body: Any = "", record: Optional[Dict[str, Any]] = None) -> None:
        rec = record or {}
        data = _stored_body(rec) if record is not None else _to_bytes(body)
        self._data = data
        self.body = _EventBody(data)
        self.properties: Dict[str, Any] = dict(rec.get("Properties") or {})
        self.sequence_number: int = int(rec.get("SequenceNumber", 0))
        self.offset: str = str(rec.get("Offset", self.sequence_number))
        self.partition_key: Optional[str] = rec.get("PartitionKey")
        self.enqueued_time: Optional[datetime] = _parse(rec.get("EnqueuedTime"))
        self.message_id: Optional[str] = rec.get("MessageId")
        self.content_type: Optional[str] = rec.get("ContentType")
        self.correlation_id: Optional[str] = rec.get("CorrelationId")
        self.partition_id: str = str(rec.get("PartitionId", "0"))
        self.system_properties: Dict[Any, Any] = {
            b"x-opt-sequence-number": self.sequence_number, b"x-opt-offset": self.offset.encode(),
            b"x-opt-enqueued-time": self.enqueued_time, b"x-opt-partition-key": self.partition_key,
            "x-opt-sequence-number": self.sequence_number,  # key used by the 0.1.0 fake
        }

    def body_as_str(self, encoding: str = "UTF-8") -> str:
        return self._data.decode(encoding)

    def body_as_json(self, encoding: str = "UTF-8") -> Any:
        return json.loads(self.body_as_str(encoding))

    def __str__(self) -> str:
        return (f"{{ body: '{self.body_as_str()}', properties: {self.properties}, offset: '{self.offset}', "
                f"sequence_number: {self.sequence_number}, partition_key: {self.partition_key!r}, "
                f"enqueued_time: {self.enqueued_time!r} }}")

    __repr__ = __str__


class _MockEventDataBatch:
    """``producer.create_batch()``."""

    def __init__(self, max_size_in_bytes: Optional[int] = None, partition_id: Optional[str] = None,
                 partition_key: Optional[str] = None) -> None:
        self._events: List[Any] = []
        self.max_size_in_bytes = max_size_in_bytes or 1048576
        self._size = 0
        self._partition_id = partition_id
        self._partition_key = partition_key

    def add(self, event_data: Any) -> None:
        size = len(_body_bytes(event_data)) + 64
        if self._size + size > self.max_size_in_bytes:
            raise ValueError("EventDataBatch has reached its size limit: {}".format(self.max_size_in_bytes))
        self._events.append(event_data)
        self._size += size

    @property
    def size_in_bytes(self) -> int:
        return self._size

    def __len__(self) -> int:
        return len(self._events)


def _to_bytes(value: Any) -> bytes:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value).encode("utf-8")
    return str(value).encode("utf-8")


def _body_bytes(event: Any) -> bytes:
    if isinstance(event, (bytes, bytearray, str, dict, list)):
        return _to_bytes(event)
    data = getattr(event, "_data", None)
    if isinstance(data, bytes):
        return data
    as_str = getattr(event, "body_as_str", None)
    if callable(as_str):
        try:
            return b"".join(bytes(c) if isinstance(c, (bytes, bytearray)) else str(c).encode("utf-8")
                            for c in event.body)
        except TypeError:
            return as_str().encode("utf-8")
    body = getattr(event, "body", "")
    return _to_bytes(body if isinstance(body, (bytes, str, dict, list)) else str(body))


def _record(event: Any, partition_id: str, partition_key: Optional[str]) -> Dict[str, Any]:
    data = _body_bytes(event)
    try:
        body, encoding = data.decode("utf-8"), None
    except UnicodeDecodeError:
        body, encoding = base64.b64encode(data).decode(), "base64"
    rec: Dict[str, Any] = {"MessageId": str(getattr(event, "message_id", None) or uuid.uuid4()), "Body": body,
                           "status": "queued", "PartitionId": partition_id, "EnqueuedTime": _now().isoformat()}
    if encoding:
        rec["BodyEncoding"] = encoding
    if partition_key is not None:
        rec["PartitionKey"] = partition_key
    props = getattr(event, "properties", None)
    if props:
        rec["Properties"] = {(k.decode() if isinstance(k, bytes) else str(k)):
                             (v.decode() if isinstance(v, bytes) else v) for k, v in props.items()}
    for attr, key in (("content_type", "ContentType"), ("correlation_id", "CorrelationId")):
        value = getattr(event, attr, None)
        if value is not None:
            rec[key] = value
    return rec


def _stored_body(rec: Dict[str, Any]) -> bytes:
    body = rec.get("Body", "")
    if rec.get("BodyEncoding") == "base64":
        return base64.b64decode(body)
    return body.encode("utf-8") if isinstance(body, str) else _to_bytes(body)


def _parse(value: Any) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(value)) if value else None
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# The log of one hub
# ---------------------------------------------------------------------------

class _Hub:
    def __init__(self, sm: "StorageManager", name: str) -> None:
        self.sm = sm
        self.name = name
        self.collection = f"eh_{name}"

    def events(self, partition_id: Optional[str] = None) -> List[Dict[str, Any]]:
        rows = [r["value"] for r in self.sm.nosql.list(self.collection)]
        for index, rec in enumerate(rows):  # events written by the 0.1.0 fake have no sequence number
            rec.setdefault("PartitionId", "0")
            rec.setdefault("SequenceNumber", index)
        rows.sort(key=lambda r: r["SequenceNumber"])
        return [r for r in rows if partition_id is None or r["PartitionId"] == partition_id]

    def append(self, records: Sequence[Dict[str, Any]]) -> None:
        with _lock:
            last: Dict[str, int] = {}
            for rec in self.events():
                last[rec["PartitionId"]] = max(last.get(rec["PartitionId"], -1), rec["SequenceNumber"])
            for rec in records:
                seq = last.get(rec["PartitionId"], -1) + 1
                last[rec["PartitionId"]] = seq
                self.sm.nosql.put(self.collection, uuid.uuid4().hex,
                                  {**rec, "SequenceNumber": seq, "Offset": str(seq)})

    def position(self, group: str, partition_id: str) -> Optional[int]:
        value = (self.sm.nosql.get(_POSITIONS, f"{self.name}/{group}/{partition_id}") or {}).get("sequence_number")
        return int(value) if value is not None else None

    def save_position(self, group: str, partition_id: str, sequence_number: int) -> None:
        self.sm.nosql.put(_POSITIONS, f"{self.name}/{group}/{partition_id}",
                          {"sequence_number": sequence_number, "updated": _now().isoformat()})

    def properties(self) -> Dict[str, Any]:
        return {"eventhub_name": self.name, "created_at": _now(), "partition_ids": list(PARTITION_IDS)}

    def partition_properties(self, partition_id: str) -> Dict[str, Any]:
        events = self.events(partition_id)
        last = events[-1] if events else None
        return {"eventhub_name": self.name, "id": partition_id,
                "beginning_sequence_number": events[0]["SequenceNumber"] if events else 0,
                "last_enqueued_sequence_number": last["SequenceNumber"] if last else -1,
                "last_enqueued_offset": str(last["Offset"]) if last else "-1",
                "last_enqueued_time_utc": _parse(last["EnqueuedTime"]) if last else None,
                "is_empty": not events}


def _partition_for(partition_id: Optional[str], partition_key: Optional[str]) -> str:
    if partition_id is not None:
        return str(partition_id)
    if partition_key is not None:
        return PARTITION_IDS[zlib.crc32(str(partition_key).encode()) % len(PARTITION_IDS)]
    return PARTITION_IDS[0]


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

class _MockEventHubProducerClient(_CtxMixin):
    def __init__(self, hub_name: str, storage: Any, plugin: Any = None) -> None:
        self._hub = hub_name
        self._storage = storage
        self._plugin = plugin
        self.eventhub_name = hub_name

    def create_batch(self, *, partition_id: Optional[str] = None, partition_key: Optional[str] = None,
                     max_size_in_bytes: Optional[int] = None, **_: Any) -> _MockEventDataBatch:
        return _MockEventDataBatch(max_size_in_bytes, partition_id, partition_key)

    def send_batch(self, event_data_batch: Any, *, partition_id: Optional[str] = None,
                   partition_key: Optional[str] = None, **_: Any) -> None:
        if isinstance(event_data_batch, _MockEventDataBatch) or hasattr(event_data_batch, "_events"):
            events = list(event_data_batch._events)
            partition_id = partition_id or getattr(event_data_batch, "_partition_id", None)
            partition_key = partition_key or getattr(event_data_batch, "_partition_key", None)
        elif isinstance(event_data_batch, (list, tuple)):
            events = list(event_data_batch)
        else:
            events = [event_data_batch]
        target = _partition_for(partition_id, partition_key)
        amqp_call(self._plugin, "eventhubs", "send", self._hub,
                  lambda: _Hub(self._storage, self._hub).append([_record(e, target, partition_key) for e in events]),
                  kind="producer", context={"events": events, "partition_id": target})

    def send_event(self, event_data: Any, **kwargs: Any) -> None:
        self.send_batch([event_data], **kwargs)

    def get_eventhub_properties(self) -> Dict[str, Any]:
        return _Hub(self._storage, self._hub).properties()

    def get_partition_ids(self) -> List[str]:
        return list(PARTITION_IDS)

    def get_partition_properties(self, partition_id: str) -> Dict[str, Any]:
        return _Hub(self._storage, self._hub).partition_properties(str(partition_id))

    def close(self) -> None:
        pass


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

class PartitionContext:
    """What ``on_event`` receives first, as in the SDK."""

    def __init__(self, consumer: "_MockEventHubConsumerClient", partition_id: str) -> None:
        self._consumer = consumer
        self.partition_id = partition_id
        self.eventhub_name = consumer._hub
        self.consumer_group = consumer._consumer_group
        self.fully_qualified_namespace = consumer.fully_qualified_namespace
        self.last_enqueued_event_properties: Dict[str, Any] = {}

    def update_checkpoint(self, event: Any = None, **_: Any) -> Done:
        """Save the group's position. Returns an awaitable, so ``await ctx.update_checkpoint(e)`` works too."""
        if event is not None and getattr(event, "partition_id", self.partition_id) == self.partition_id:
            self._consumer._hub_log().save_position(self.consumer_group, self.partition_id,
                                                    int(getattr(event, "sequence_number", 0)))
        return DONE


class _MockEventHubConsumerClient(_CtxMixin):
    def __init__(self, hub_name: str, consumer_group: str = "$Default",
                 storage: Any = None, plugin: Any = None, namespace: str = "") -> None:
        self._hub = hub_name
        self._consumer_group = consumer_group
        self._storage = storage
        self._plugin = plugin
        self._closed = False
        self.eventhub_name = hub_name
        self.fully_qualified_namespace = namespace or "mock.servicebus.windows.net"

    def _hub_log(self) -> _Hub:
        return _Hub(self._storage, self._hub)

    # -- what a receive call delivers -----------------------------------------

    def _pending(self, partition_ids: Sequence[str], starting_position: Any, inclusive: Any) -> List[_MockEventData]:
        hub = self._hub_log()
        out: List[_MockEventData] = []
        for pid in partition_ids:
            start = starting_position.get(pid) if isinstance(starting_position, dict) else starting_position
            incl = inclusive.get(pid, False) if isinstance(inclusive, dict) else bool(inclusive)
            events = hub.events(pid)
            if start is None:
                saved = hub.position(self._consumer_group, pid)
                events = [e for e in events if saved is None or e["SequenceNumber"] > saved]
            elif start in ("-1", "@earliest", -1):
                pass
            elif start == "@latest":
                events = []
            elif isinstance(start, datetime):
                stamp = start if start.tzinfo else start.replace(tzinfo=timezone.utc)
                events = [e for e in events if (_parse(e["EnqueuedTime"]) or stamp) >= stamp]
            else:  # a sequence number (int) or an offset (str)
                number = int(start)
                events = [e for e in events if e["SequenceNumber"] > number or (incl and e["SequenceNumber"] == number)]
            out.extend(_MockEventData(record=e) for e in events)
        return out

    def _deliveries(self, partition_id: Optional[str], starting_position: Any,
                    inclusive: Any) -> Dict[str, List[_MockEventData]]:
        partitions = [str(partition_id)] if partition_id is not None else list(PARTITION_IDS)

        def adapt(result: Any) -> List[_MockEventData]:
            items = [] if result is None else result if isinstance(result, list) else [result]
            return [e if isinstance(e, _MockEventData) else _MockEventData(
                        e if isinstance(e, (str, bytes)) else json.dumps(e, default=str)) for e in items]

        events = amqp_call(self._plugin, "eventhubs", "receive", self._hub,
                           lambda: self._pending(partitions, starting_position, inclusive), kind="consumer",
                           context={"consumer_group": self._consumer_group, "partition_id": partition_id},
                           generic=[], adapt=adapt)
        by_partition: Dict[str, List[_MockEventData]] = {pid: [] for pid in partitions}
        for event in events:
            by_partition.setdefault(event.partition_id if event.partition_id in by_partition else partitions[0],
                                    []).append(event)
        return by_partition

    def _advance(self, event: _MockEventData) -> None:
        if event.message_id is not None:  # real events (not handler/rule answers) move the group forward
            self._hub_log().save_position(self._consumer_group, event.partition_id, event.sequence_number)

    def _plan(self, *, batch: Optional[int], max_wait_time: Any, partition_id: Optional[str],
              starting_position: Any, starting_position_inclusive: Any) -> Iterator[Tuple[str, Any]]:
        """``(partition_id, event | [events] | None | [])`` in delivery order; stops after ``close()``."""
        for pid, events in self._deliveries(partition_id, starting_position, starting_position_inclusive).items():
            if self._closed:
                return
            if max_wait_time and not events:
                yield pid, ([] if batch else None)
            if batch:
                for i in range(0, len(events), batch):
                    chunk = events[i:i + batch]
                    yield pid, chunk
                    for e in chunk:
                        self._advance(e)
                    if self._closed:
                        return
            else:
                for event in events:
                    yield pid, event
                    self._advance(event)
                    if self._closed:
                        return

    # -- the SDK API ---------------------------------------------------------

    def receive(self, on_event: Callable[..., Any], *, max_wait_time: Any = None, partition_id: Optional[str] = None,
                starting_position: Any = None, starting_position_inclusive: Any = False,
                on_error: Optional[Callable[..., Any]] = None, on_partition_initialize: Optional[Callable] = None,
                on_partition_close: Optional[Callable] = None, **_: Any) -> None:
        """Deliver every pending event to ``on_event(partition_context, event)``, then return."""
        self._closed = False
        self._run(on_event, None, max_wait_time, partition_id, starting_position, starting_position_inclusive,
                  on_error, on_partition_initialize, on_partition_close)

    def receive_batch(self, on_event_batch: Any = None, *args: Any, max_batch_size: Optional[int] = None,
                      max_wait_time: Any = None, partition_id: Optional[str] = None, starting_position: Any = None,
                      starting_position_inclusive: Any = False, on_error: Optional[Callable[..., Any]] = None,
                      on_partition_initialize: Optional[Callable] = None,
                      on_partition_close: Optional[Callable] = None, **_: Any) -> Any:
        """``on_event_batch(partition_context, [events])`` per batch, then return.

        The 0.1.0 form ``receive_batch(partition_id="0", max_batch_size=1)``,
        which returns a list, still works.
        """
        if not callable(on_event_batch):
            # 0.1.0 form: receive_batch(partition_id="0", max_batch_size=1) -> the next events, as a list.
            # As in 0.1.0 the partition argument does not narrow the result.
            if args:
                max_batch_size = int(args[0])
            events = [e for chunk in self._deliveries(None, starting_position, starting_position_inclusive).values()
                      for e in chunk][:max_batch_size or 1]
            for e in events:
                self._advance(e)
            return events
        self._closed = False
        self._run(on_event_batch, max_batch_size or 300, max_wait_time, partition_id, starting_position,
                  starting_position_inclusive, on_error, on_partition_initialize, on_partition_close)
        return None

    def _steps(self, deliver: Callable[..., Any], batch: Optional[int], max_wait_time: Any,
               partition_id: Optional[str], starting_position: Any, inclusive: Any,
               on_init: Optional[Callable], on_close: Optional[Callable]
               ) -> Iterator[Tuple[Callable[..., Any], tuple, Optional[PartitionContext]]]:
        """The callbacks to make, in order: ``(callback, args, context for on_error)``.

        A partition's position moves on only after its callback returned.
        """
        contexts: Dict[str, PartitionContext] = {}
        for pid, item in self._plan(batch=batch, max_wait_time=max_wait_time, partition_id=partition_id,
                                    starting_position=starting_position, starting_position_inclusive=inclusive):
            ctx = contexts.get(pid)
            if ctx is None:
                ctx = contexts[pid] = PartitionContext(self, pid)
                if on_init is not None:
                    yield on_init, (ctx,), None
            yield deliver, (ctx, item), ctx
        if on_close is not None:
            for ctx in contexts.values():
                yield on_close, (ctx, _close_reason()), None

    def _run(self, deliver: Callable[..., Any], batch: Optional[int], max_wait_time: Any,
             partition_id: Optional[str], starting_position: Any, inclusive: Any, on_error: Optional[Callable],
             on_init: Optional[Callable], on_close: Optional[Callable]) -> None:
        for callback, args, ctx in self._steps(deliver, batch, max_wait_time, partition_id, starting_position,
                                               inclusive, on_init, on_close):
            try:
                callback(*args)
            except Exception as exc:
                if on_error is None or ctx is None:
                    raise
                on_error(ctx, exc)

    async def _run_async(self, deliver: Callable[..., Any], batch: Optional[int], max_wait_time: Any,
                         partition_id: Optional[str], starting_position: Any, inclusive: Any,
                         on_error: Optional[Callable], on_init: Optional[Callable],
                         on_close: Optional[Callable]) -> None:
        """:meth:`_run` for ``azure.eventhub.aio``, whose callbacks are coroutines."""
        for callback, args, ctx in self._steps(deliver, batch, max_wait_time, partition_id, starting_position,
                                               inclusive, on_init, on_close):
            try:
                result = callback(*args)
                if inspect.isawaitable(result):
                    await result
            except Exception as exc:
                if on_error is None or ctx is None:
                    raise
                result = on_error(ctx, exc)
                if inspect.isawaitable(result):
                    await result

    def get_eventhub_properties(self) -> Dict[str, Any]:
        return self._hub_log().properties()

    def get_partition_ids(self) -> List[str]:
        return list(PARTITION_IDS)

    def get_partition_properties(self, partition_id: str) -> Dict[str, Any]:
        return self._hub_log().partition_properties(str(partition_id))

    def close(self) -> None:
        self._closed = True


class _MockAsyncEventHubConsumerClient(_MockEventHubConsumerClient):
    """``azure.eventhub.aio.EventHubConsumerClient``: the same consumer, with coroutine methods."""

    async def receive(self, on_event: Callable[..., Any], *, max_wait_time: Any = None,  # type: ignore[override]
                      partition_id: Optional[str] = None, starting_position: Any = None,
                      starting_position_inclusive: Any = False, on_error: Optional[Callable[..., Any]] = None,
                      on_partition_initialize: Optional[Callable] = None,
                      on_partition_close: Optional[Callable] = None, **_: Any) -> None:
        self._closed = False
        await self._run_async(on_event, None, max_wait_time, partition_id, starting_position,
                              starting_position_inclusive, on_error, on_partition_initialize, on_partition_close)

    async def receive_batch(self, on_event_batch: Callable[..., Any], *,  # type: ignore[override]
                            max_batch_size: int = 300, max_wait_time: Any = None,
                            partition_id: Optional[str] = None, starting_position: Any = None,
                            starting_position_inclusive: Any = False, on_error: Optional[Callable[..., Any]] = None,
                            on_partition_initialize: Optional[Callable] = None,
                            on_partition_close: Optional[Callable] = None, **_: Any) -> None:
        self._closed = False
        await self._run_async(on_event_batch, max_batch_size, max_wait_time, partition_id, starting_position,
                              starting_position_inclusive, on_error, on_partition_initialize, on_partition_close)

    async def get_eventhub_properties(self) -> Dict[str, Any]:  # type: ignore[override]
        return super().get_eventhub_properties()

    async def get_partition_ids(self) -> List[str]:  # type: ignore[override]
        return super().get_partition_ids()

    async def get_partition_properties(self, partition_id: str) -> Dict[str, Any]:  # type: ignore[override]
        return super().get_partition_properties(partition_id)

    async def close(self) -> None:  # type: ignore[override]
        self._closed = True

    async def __aenter__(self) -> "_MockAsyncEventHubConsumerClient":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()


class _MockAsyncEventHubProducerClient(_MockEventHubProducerClient):
    """``azure.eventhub.aio.EventHubProducerClient``."""

    async def create_batch(self, **kwargs: Any) -> _MockEventDataBatch:  # type: ignore[override]
        return super().create_batch(**kwargs)

    async def send_batch(self, event_data_batch: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().send_batch(event_data_batch, **kwargs)

    async def send_event(self, event_data: Any, **kwargs: Any) -> None:  # type: ignore[override]
        super().send_batch([event_data], **kwargs)

    async def get_eventhub_properties(self) -> Dict[str, Any]:  # type: ignore[override]
        return super().get_eventhub_properties()

    async def get_partition_ids(self) -> List[str]:  # type: ignore[override]
        return super().get_partition_ids()

    async def get_partition_properties(self, partition_id: str) -> Dict[str, Any]:  # type: ignore[override]
        return super().get_partition_properties(partition_id)

    async def close(self) -> None:  # type: ignore[override]
        pass

    async def __aenter__(self) -> "_MockAsyncEventHubProducerClient":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()


def _close_reason() -> Any:
    try:
        from azure.eventhub import CloseReason  # type: ignore

        return CloseReason.SHUTDOWN
    except ImportError:  # pragma: no cover
        return "SHUTDOWN"


def handle_eventhubs(
    sm: "StorageManager", parsed: dict, request: object,
    method: str, url: str, tpl: dict,
) -> Optional[FakeAzureResponse]:
    hub_name = parsed["container"]
    namespace = parsed.get("account", "default")
    q_key = f"eh_{namespace}_{hub_name}"

    if method == "POST" and "/messages" in url:
        raw = _get_body(request)
        msg_id = str(uuid.uuid4())
        content = raw.decode("utf-8", errors="replace") if raw else ""
        sm.nosql.put(q_key, msg_id, {
            "MessageId": msg_id, "Body": content, "status": "queued",
        })
        status = tpl.get("POST", {}).get("status", 201)
        return FakeAzureResponse(
            status, {"Location": "/" + hub_name + "/messages/" + msg_id}, b"")

    if method == "POST" and "/consumergroups" in url:
        resp = dict(tpl.get("consumergroup", {"name": "$Default"}))
        return FakeAzureResponse(200, _JSON_HDR, _enc(resp))

    if method == "GET" and "/consumergroups" in url:
        resp = dict(tpl.get("consumergroup", {"name": "$Default"}))
        return FakeAzureResponse(200, _JSON_HDR, _enc(resp))

    if method in ("GET", "DELETE") and "/messages" in url:
        records = sm.nosql.query(q_key, status="queued")
        if records:
            rec = records[0]
            sm.nosql.put(q_key, rec["key"], {**rec["value"], "status": "locked"})
            body_bytes = rec["value"].get("Body", "").encode("utf-8")
            bp_tpl = dict(tpl.get("broker_properties_template", {}))
            broker = {**bp_tpl,
                      "MessageId": rec["key"],
                      "LockToken": str(uuid.uuid4())}
            status = tpl.get("GET", {}).get("status", 200)
            return FakeAzureResponse(
                status, {"BrokerProperties": json.dumps(broker)}, body_bytes)
        return FakeAzureResponse(204, {}, b"")

    if method == "GET":
        resp = dict(tpl.get("GET", {}))
        resp.setdefault("name", hub_name)
        return FakeAzureResponse(200, _JSON_HDR, _enc(resp))

    if method == "PUT":
        resp = dict(tpl.get("PUT", {}))
        resp.setdefault("name", hub_name)
        return FakeAzureResponse(200, _JSON_HDR, _enc(resp))

    if method == "DELETE":
        sm.nosql.delete(q_key, hub_name)
        return FakeAzureResponse(200, {}, b"")

    return None
