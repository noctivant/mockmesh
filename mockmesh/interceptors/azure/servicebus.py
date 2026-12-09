"""Azure Service Bus – queues, topics and subscriptions, emulated in-process.

``ServiceBusClient(...)`` and ``ServiceBusClient.from_connection_string(...)``
return :class:`_MockServiceBusClient`; Service Bus speaks AMQP, so there is no
HTTP to intercept. Messages are kept in the workspace (``nosql/…/sb_<entity>``)
and every send / receive / peek / schedule goes through the shared pipeline:
handlers ``register_handler("azure", "servicebus.receive", fn)`` (or
``"servicebus.receive:<entity>"``), rules ``{"service": "servicebus",
"operation": …, "entity": …}``.

Emulated:

* senders – ``send_messages`` (one, a list or a batch), ``create_message_batch``,
  ``schedule_messages`` / ``cancel_scheduled_messages``;
* receivers – peek-lock and receive-and-delete, ``receive_messages``, iteration,
  ``peek_messages``, ``complete`` / ``abandon`` / ``dead_letter`` / ``defer``,
  ``receive_deferred_messages``, ``renew_message_lock``; a message whose lock
  expires is delivered again, and one abandoned 10 times is dead-lettered;
* the dead-letter sub-queue (``sub_queue=ServiceBusSubQueue.DEAD_LETTER``),
  session filtering (``session_id=``);
* topics: a message sent to a topic is copied to every subscription whose rules
  accept it – SQL filters (``SqlRuleFilter``, evaluated by SQLite: comparisons,
  ``AND`` / ``OR`` / ``NOT``, ``IN``, ``LIKE``, ``IS NULL``, ``EXISTS``,
  ``sys.*`` and user properties) and ``CorrelationRuleFilter``; rules are managed
  with ``ServiceBusAdministrationClient`` (:mod:`.servicebus_admin`). A
  subscription first used *after* messages were sent still receives them.

Not emulated: rule actions, session state and locks, transactions.
"""
from __future__ import annotations

import base64
import json
import re
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Sequence, Tuple

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.azure.utils import _CtxMixin, amqp_call
from mockmesh.interceptors.responses import FakeAzureResponse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.azure.servicebus")

LOCK_DURATION = timedelta(seconds=60)
MAX_DELIVERY_COUNT = 10
_DEAD_LETTER = "/$deadletterqueue"
_TOPICS = "sb__topics"
_sequence_lock = threading.Lock()

#: ServiceBusMessage attribute -> stored key
_PROPERTIES: Tuple[Tuple[str, str], ...] = (
    ("application_properties", "ApplicationProperties"), ("content_type", "ContentType"),
    ("correlation_id", "CorrelationId"), ("subject", "Subject"), ("session_id", "SessionId"),
    ("partition_key", "PartitionKey"), ("to", "To"), ("reply_to", "ReplyTo"),
    ("reply_to_session_id", "ReplyToSessionId"),
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _parse(value: Any) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(value)) if value else None
    except ValueError:
        return None


def _collection(entity: str) -> str:
    return "sb_" + entity


def _text(value: Any) -> Any:
    return value.decode("utf-8", errors="replace") if isinstance(value, (bytes, bytearray)) else value


def _to_bytes(value: Any) -> bytes:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value).encode("utf-8")
    return str(value).encode("utf-8")


def _join_chunks(chunks: Any) -> Optional[bytes]:
    try:
        return b"".join(bytes(c) if isinstance(c, (bytes, bytearray, memoryview)) else str(c).encode("utf-8")
                        for c in chunks)
    except TypeError:
        return None


def _body_bytes(msg: Any) -> bytes:
    """The payload of a ``ServiceBusMessage`` (or of a plain ``str`` / ``bytes`` / ``dict``)."""
    if isinstance(msg, (bytes, bytearray, str, dict, list)):
        return _to_bytes(msg)
    for source in (msg, getattr(msg, "_raw_amqp_message", None)):
        body = getattr(source, "body", None) if source is not None else None
        if body is None:
            continue
        if isinstance(body, (bytes, bytearray, str, dict)):
            return _to_bytes(body)
        if hasattr(body, "__iter__"):
            joined = _join_chunks(body)
            if joined is not None:
                return joined
    return b""


def _extract_sb_body(msg: Any) -> str:
    """Kept for compatibility: the message body as text."""
    return _body_bytes(msg).decode("utf-8", errors="replace")


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(_text(k)): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (bytes, bytearray)):
        return _text(value)
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, datetime):
        return _iso(value)
    return value


def _record(msg: Any) -> Dict[str, Any]:
    """A stored message (the layout the REST emulator below shares)."""
    data = _body_bytes(msg)
    try:
        body, encoding = data.decode("utf-8"), None
    except UnicodeDecodeError:
        body, encoding = base64.b64encode(data).decode(), "base64"
    rec: Dict[str, Any] = {"MessageId": str(getattr(msg, "message_id", None) or uuid.uuid4()),
                           "Body": body, "status": "queued", "DeliveryCount": 0,
                           "EnqueuedTime": _iso(_now())}
    if encoding:
        rec["BodyEncoding"] = encoding
    for attr, key in _PROPERTIES:
        value = getattr(msg, attr, None)
        if value not in (None, {}, ""):
            rec[key] = _jsonable(value)
    ttl = getattr(msg, "time_to_live", None)
    if ttl:
        rec["TimeToLive"] = _jsonable(ttl)
    scheduled = getattr(msg, "scheduled_enqueue_time_utc", None)
    if isinstance(scheduled, datetime):
        rec["ScheduledEnqueueTime"] = _iso(scheduled)
        rec["status"] = "scheduled"
    return rec


def _stored_body(rec: Dict[str, Any]) -> bytes:
    body = rec.get("Body", "")
    if rec.get("BodyEncoding") == "base64":
        return base64.b64decode(body)
    return body.encode("utf-8") if isinstance(body, str) else _to_bytes(body)


def _flatten(message: Any) -> List[Any]:
    items = message if isinstance(message, (list, tuple)) else [message]
    out: List[Any] = []
    for item in items:
        batch = getattr(item, "_messages", None)
        out.extend(batch if isinstance(batch, list) else [item])
    return out


# ---------------------------------------------------------------------------
# Storage of one entity (queue, subscription or dead-letter sub-queue)
# ---------------------------------------------------------------------------

class _Entity:
    def __init__(self, sm: "StorageManager", name: str) -> None:
        self.sm = sm
        self.name = name
        self.collection = _collection(name)

    def records(self) -> List[Tuple[str, Dict[str, Any]]]:
        rows = [(r["key"], r["value"]) for r in self.sm.nosql.list(self.collection)]
        return sorted(rows, key=lambda kv: kv[1].get("SequenceNumber", 0))

    def add(self, records: Sequence[Dict[str, Any]]) -> List[int]:
        numbers = []
        with _sequence_lock:
            last = max((r.get("SequenceNumber", 0) for _, r in self.records()), default=0)
            for rec in records:
                last += 1
                rec = {**rec, "SequenceNumber": last}
                self.sm.nosql.put(self.collection, uuid.uuid4().hex, rec)
                numbers.append(last)
        return numbers

    def put(self, key: str, rec: Dict[str, Any]) -> None:
        self.sm.nosql.put(self.collection, key, rec)

    def get(self, key: str) -> Optional[Dict[str, Any]]:
        return self.sm.nosql.get(self.collection, key)

    def available(self, session_id: Optional[str] = None) -> List[Tuple[str, Dict[str, Any]]]:
        """Messages a receiver may take now: queued, due scheduled, or whose lock expired."""
        now = _now()
        out = []
        for key, rec in self.records():
            status = rec.get("status")
            if status == "scheduled":
                due = _parse(rec.get("ScheduledEnqueueTime"))
                if due is not None and due > now:
                    continue
            elif status == "locked":
                until = _parse(rec.get("LockedUntil"))
                if until is not None and until > now:
                    continue
            elif status != "queued":
                continue
            if session_id is not None and rec.get("SessionId") != session_id:
                continue
            out.append((key, rec))
        return out


def _register_subscription(sm: "StorageManager", topic: str, subscription: str) -> None:
    """Remember the subscription; on first use it receives what the topic already got."""
    with _sequence_lock:
        info = sm.nosql.get(_TOPICS, topic) or {"subscriptions": []}
        if subscription in info["subscriptions"]:
            return
        info["subscriptions"].append(subscription)
        sm.nosql.put(_TOPICS, topic, info)
    history = [rec for _, rec in _Entity(sm, topic).records()]
    if history:
        fresh = [{k: v for k, v in rec.items() if k not in ("SequenceNumber",)} for rec in history]
        _Entity(sm, f"{topic}/subscriptions/{subscription}").add(fresh)


def _subscriptions(sm: "StorageManager", topic: str) -> List[str]:
    return list((sm.nosql.get(_TOPICS, topic) or {}).get("subscriptions", []))


#: CorrelationRuleFilter attribute -> stored message key
_CORRELATION = (("correlation_id", "CorrelationId"), ("message_id", "MessageId"), ("to", "To"),
                ("reply_to", "ReplyTo"), ("label", "Subject"), ("session_id", "SessionId"),
                ("reply_to_session_id", "ReplyToSessionId"), ("content_type", "ContentType"))


def _sql_value(value: Any) -> Any:
    return json.dumps(value) if isinstance(value, (dict, list)) else value


def _sql_matches(expression: str, rec: Dict[str, Any]) -> bool:
    """A Service Bus SQL filter against a stored message, evaluated by SQLite.

    System properties are ``sys.<Name>``; user properties ``user.<name>`` or bare
    names. A property the message lacks is NULL, as in Service Bus.
    """
    system = {key: rec.get(key) for _, key in _CORRELATION}
    system["Label"] = rec.get("Subject")
    user = dict(rec.get("ApplicationProperties") or {})
    sql = re.sub(r"\bEXISTS\s*\(\s*([\w.]+)\s*\)", r"(\1 IS NOT NULL)", expression, flags=re.I)

    def columns(values: Dict[str, Any]) -> str:
        return ", ".join(f'? AS "{name.replace(chr(34), "")}"' for name in values) or "NULL AS _"

    with sqlite3.connect(":memory:") as db:
        while True:
            query = f'SELECT ({sql}) FROM (SELECT {columns(system)}) AS sys, (SELECT {columns(user)}) AS "user"'
            try:
                params = [_sql_value(v) for v in (*system.values(), *user.values())]
                return bool(db.execute(query, params).fetchone()[0])
            except sqlite3.OperationalError as exc:
                missing = re.fullmatch(r"no such column: (?:user\.)?(\w+)", str(exc))
                if missing is None or missing.group(1) in user:
                    raise
                user[missing.group(1)] = None


def rule_matches(spec: Dict[str, Any], rec: Dict[str, Any]) -> bool:
    if "sql" in spec:
        return _sql_matches(spec["sql"], rec)
    props = rec.get("ApplicationProperties") or {}
    return all(rec.get(key) == value for key, value in spec.get("correlation", {}).items()) and \
        all(props.get(key) == value for key, value in spec.get("properties", {}).items())


def _accepts(info: Dict[str, Any], subscription: str, rec: Dict[str, Any]) -> bool:
    """Whether a subscription's rules take the message (no rules recorded: ``$Default``, take all)."""
    rules = info.get("rules", {}).get(subscription)
    return rules is None or any(rule_matches(spec, rec) for spec in rules.values())


# ---------------------------------------------------------------------------
# Messages
# ---------------------------------------------------------------------------

class _MockServiceBusReceivedMessage:
    """Behaves like ``azure.servicebus.ServiceBusReceivedMessage``."""

    def __init__(self, body_bytes: bytes, nosql_key: str = "", queue_key: str = "", storage: Any = None,
                 record: Optional[Dict[str, Any]] = None, entity: Optional[_Entity] = None) -> None:
        rec = record or {}
        self._body_bytes = body_bytes
        self._nosql_key = nosql_key
        self._queue_key = queue_key
        self._storage = storage
        self._entity = entity
        self._settled = False
        self.message_id = rec.get("MessageId", nosql_key or str(uuid.uuid4()))
        self.sequence_number = int(rec.get("SequenceNumber", 0))
        self.enqueued_sequence_number = self.sequence_number
        self.delivery_count = int(rec.get("DeliveryCount", 0))
        self.lock_token = rec.get("LockToken")
        self.enqueued_time_utc = _parse(rec.get("EnqueuedTime")) or _now()
        self.scheduled_enqueue_time_utc = _parse(rec.get("ScheduledEnqueueTime"))
        self.application_properties = rec.get("ApplicationProperties") or None
        self.content_type = rec.get("ContentType")
        self.correlation_id = rec.get("CorrelationId")
        self.subject = rec.get("Subject")
        self.session_id = rec.get("SessionId")
        self.partition_key = rec.get("PartitionKey")
        self.to = rec.get("To")
        self.reply_to = rec.get("ReplyTo")
        self.reply_to_session_id = rec.get("ReplyToSessionId")
        ttl = rec.get("TimeToLive")
        self.time_to_live = timedelta(seconds=ttl) if isinstance(ttl, (int, float)) else None
        self.dead_letter_reason = rec.get("DeadLetterReason")
        self.dead_letter_error_description = rec.get("DeadLetterErrorDescription")
        self.dead_letter_source = rec.get("DeadLetterSource")
        self.state = 2 if rec.get("status") == "deferred" else 0

    @property
    def body(self) -> Iterator[bytes]:
        yield self._body_bytes

    @property
    def body_type(self) -> Any:
        try:
            from azure.core.amqp import AmqpMessageBodyType  # type: ignore

            return AmqpMessageBodyType.DATA
        except ImportError:  # pragma: no cover
            return "data"

    @property
    def locked_until_utc(self) -> Optional[datetime]:
        rec = self._entity.get(self._nosql_key) if self._entity is not None and self._nosql_key else None
        return _parse((rec or {}).get("LockedUntil"))

    @property
    def label(self) -> Optional[str]:  # pre-7.0 name of ``subject``
        return self.subject

    def __str__(self) -> str:
        return self._body_bytes.decode("utf-8", errors="replace")

    def __repr__(self) -> str:
        return (f"ServiceBusReceivedMessage(body={str(self)!r}, message_id={self.message_id!r}, "
                f"sequence_number={self.sequence_number}, delivery_count={self.delivery_count})")


class _MockMessageBatch:
    """``sender.create_message_batch()``."""

    def __init__(self, max_size_in_bytes: Optional[int] = None) -> None:
        self.max_size_in_bytes = max_size_in_bytes or 262144
        self._messages: List[Any] = []
        self._size = 0

    def add_message(self, message: Any) -> None:
        size = len(_body_bytes(message)) + 64
        if self._size + size > self.max_size_in_bytes:
            try:
                from azure.servicebus.exceptions import MessageSizeExceededError  # type: ignore

                raise MessageSizeExceededError(message="ServiceBusMessageBatch has reached its size limit")
            except ImportError:  # pragma: no cover
                raise ValueError("ServiceBusMessageBatch has reached its size limit") from None
        self._messages.append(message)
        self._size += size

    @property
    def size_in_bytes(self) -> int:
        return self._size

    def __len__(self) -> int:
        return len(self._messages)


# ---------------------------------------------------------------------------
# Senders and receivers
# ---------------------------------------------------------------------------

class _MockServiceBusSender(_CtxMixin):
    def __init__(self, queue_name: str, storage: Any, plugin: Any = None, *, topic: bool = False) -> None:
        self._queue = queue_name
        self._storage = storage
        self._plugin = plugin
        self._topic = topic
        self.entity_name = queue_name

    def send_messages(self, message: Any, timeout: Any = None, **_: Any) -> None:
        msgs = _flatten(message)
        amqp_call(self._plugin, "servicebus", "send", self._queue, lambda: self._send(msgs), kind="producer",
                  context={"messages": msgs, "bodies": [_extract_sb_body(m) for m in msgs]})

    def schedule_messages(self, messages: Any, schedule_time_utc: datetime, timeout: Any = None,
                          **_: Any) -> List[int]:
        msgs = _flatten(messages)

        def schedule() -> List[int]:
            records = [{**_record(m), "status": "scheduled", "ScheduledEnqueueTime": _iso(schedule_time_utc)}
                       for m in msgs]
            return self._store(records)

        return amqp_call(self._plugin, "servicebus", "schedule", self._queue, schedule, kind="producer",
                         context={"messages": msgs, "schedule_time_utc": schedule_time_utc}, generic=[])

    def cancel_scheduled_messages(self, sequence_numbers: Any, timeout: Any = None, **_: Any) -> None:
        wanted = {int(n) for n in (sequence_numbers if isinstance(sequence_numbers, (list, tuple))
                                   else [sequence_numbers])}
        entity = _Entity(self._storage, self._queue)
        for key, rec in entity.records():
            if rec.get("SequenceNumber") in wanted and rec.get("status") == "scheduled":
                self._storage.nosql.delete(entity.collection, key)

    def create_message_batch(self, max_size_in_bytes: Optional[int] = None) -> _MockMessageBatch:
        return _MockMessageBatch(max_size_in_bytes)

    def _send(self, msgs: list) -> None:
        self._store([_record(m) for m in msgs])
        _log.info("ServiceBus send_messages (mock)", extra={"mm_queue": self._queue, "mm_count": len(msgs)})

    def _store(self, records: List[Dict[str, Any]]) -> List[int]:
        numbers = _Entity(self._storage, self._queue).add(records)
        if self._topic:  # fan out to every subscription whose rules accept the message
            info = self._storage.nosql.get(_TOPICS, self._queue) or {}
            for sub in info.get("subscriptions", []):
                accepted = [rec for rec in records if _accepts(info, sub, rec)]
                if accepted:
                    _Entity(self._storage, f"{self._queue}/subscriptions/{sub}").add(accepted)
        return numbers

    def close(self) -> None:
        pass


class _MockServiceBusReceiver(_CtxMixin):
    def __init__(self, queue_name: str, storage: Any, max_wait_time: Any = None, plugin: Any = None, *,
                 receive_mode: Any = None, session_id: Optional[str] = None, **_: Any) -> None:
        self._queue = queue_name
        self._storage = storage
        self._plugin = plugin
        self._session_id = session_id
        self._delete_on_receive = "delete" in str(getattr(receive_mode, "value", receive_mode) or "").lower()
        self.entity_path = queue_name

    # -- receiving ---------------------------------------------------------

    def receive_messages(self, max_message_count: Optional[int] = 1, max_wait_time: Any = None) -> list:
        count = max_message_count or 1
        return amqp_call(self._plugin, "servicebus", "receive", self._queue,
                         lambda: self._receive(count), kind="consumer",
                         context={"max_message_count": count}, generic=[], adapt=self._adapt)

    def __iter__(self) -> Iterator[_MockServiceBusReceivedMessage]:
        while True:
            batch = self.receive_messages(1)
            if not batch:
                return
            yield from batch

    def peek_messages(self, max_message_count: int = 1, *, sequence_number: int = 0, **_: Any) -> list:
        def peek() -> list:
            entity = _Entity(self._storage, self._queue)
            rows = [(k, r) for k, r in entity.records()
                    if r.get("status") != "completed" and r.get("SequenceNumber", 0) >= sequence_number]
            return [self._message(entity, k, r) for k, r in rows[:max_message_count]]

        return amqp_call(self._plugin, "servicebus", "peek", self._queue, peek, kind="consumer",
                         context={"max_message_count": max_message_count}, generic=[], adapt=self._adapt)

    def receive_deferred_messages(self, sequence_numbers: Any, **_: Any) -> list:
        wanted = {int(n) for n in (sequence_numbers if isinstance(sequence_numbers, (list, tuple))
                                   else [sequence_numbers])}
        entity = _Entity(self._storage, self._queue)
        out = []
        for key, rec in entity.records():
            if rec.get("status") == "deferred" and rec.get("SequenceNumber") in wanted:
                out.append(self._lock(entity, key, rec))
        return out

    def _adapt(self, result: Any) -> list:
        items = [] if result is None else result if isinstance(result, list) else [result]
        return [m if isinstance(m, _MockServiceBusReceivedMessage) else _MockServiceBusReceivedMessage(
                    _to_bytes(m), str(uuid.uuid4()), _collection(self._queue), self._storage) for m in items]

    def _receive(self, max_message_count: int) -> list:
        entity = _Entity(self._storage, self._queue)
        result = []
        for key, rec in entity.available(self._session_id)[:max_message_count]:
            if self._delete_on_receive:
                entity.put(key, {**rec, "status": "completed", "DeliveryCount": rec.get("DeliveryCount", 0) + 1})
                result.append(self._message(entity, key, {**rec, "DeliveryCount": rec.get("DeliveryCount", 0) + 1}))
            else:
                result.append(self._lock(entity, key, rec))
        _log.info("ServiceBus receive_messages (mock)", extra={"mm_queue": self._queue, "mm_count": len(result)})
        return result

    def _lock(self, entity: _Entity, key: str, rec: Dict[str, Any]) -> _MockServiceBusReceivedMessage:
        rec = {**rec, "status": "locked" if rec.get("status") != "deferred" else "deferred-locked",
               "DeliveryCount": rec.get("DeliveryCount", 0) + 1, "LockToken": str(uuid.uuid4()),
               "LockedUntil": _iso(_now() + LOCK_DURATION)}
        entity.put(key, rec)
        return self._message(entity, key, rec)

    def _message(self, entity: _Entity, key: str, rec: Dict[str, Any]) -> _MockServiceBusReceivedMessage:
        return _MockServiceBusReceivedMessage(_stored_body(rec), key, entity.collection, self._storage,
                                              record=rec, entity=entity)

    # -- settling ----------------------------------------------------------

    def _held(self, msg: Any) -> Optional[Tuple[_Entity, str, Dict[str, Any]]]:
        """The stored record behind ``msg``, if this message still holds its lock."""
        entity = getattr(msg, "_entity", None)
        key = getattr(msg, "_nosql_key", "")
        if entity is None or not key:
            # messages from handlers/rules (or pre-1.0 fakes) have nothing to settle
            if key and getattr(msg, "_queue_key", "") and self._storage is not None:
                entity = _Entity(self._storage, str(msg._queue_key)[len("sb_"):])
            else:
                return None
        rec = entity.get(key)
        if rec is None or getattr(msg, "_settled", False):
            return None
        return entity, key, rec

    def complete_message(self, msg: Any) -> None:
        held = self._held(msg)
        if held:
            entity, key, rec = held
            entity.put(key, {**rec, "status": "completed"})
            msg._settled = True

    def abandon_message(self, msg: Any, **_: Any) -> None:
        held = self._held(msg)
        if not held:
            return
        entity, key, rec = held
        if rec.get("DeliveryCount", 0) >= MAX_DELIVERY_COUNT:
            self._move_to_dead_letter(entity, key, rec, "MaxDeliveryCountExceeded",
                                      f"Message could not be consumed after {MAX_DELIVERY_COUNT} delivery attempts.")
        else:
            entity.put(key, {**rec, "status": "deferred" if rec.get("status") == "deferred-locked" else "queued",
                             "LockedUntil": None})
        msg._settled = True

    def dead_letter_message(self, msg: Any, reason: Optional[str] = None, error_description: Optional[str] = None,
                            **_: Any) -> None:
        held = self._held(msg)
        if held:
            self._move_to_dead_letter(*held, reason, error_description)
            msg._settled = True

    def defer_message(self, msg: Any, **_: Any) -> None:
        held = self._held(msg)
        if held:
            entity, key, rec = held
            entity.put(key, {**rec, "status": "deferred", "LockedUntil": None})
            msg._settled = True

    def renew_message_lock(self, msg: Any, **_: Any) -> datetime:
        held = self._held(msg)
        until = _now() + LOCK_DURATION
        if held:
            entity, key, rec = held
            entity.put(key, {**rec, "LockedUntil": _iso(until)})
        return until

    def _move_to_dead_letter(self, entity: _Entity, key: str, rec: Dict[str, Any], reason: Optional[str],
                             description: Optional[str]) -> None:
        dead = {**rec, "status": "queued", "LockedUntil": None, "LockToken": None,
                "DeadLetterSource": entity.name}
        if reason is not None:
            dead["DeadLetterReason"] = reason
        if description is not None:
            dead["DeadLetterErrorDescription"] = description
        _Entity(self._storage, entity.name + _DEAD_LETTER).put(key, dead)
        self._storage.nosql.delete(entity.collection, key)

    def close(self) -> None:
        pass


class _MockServiceBusClient(_CtxMixin):
    def __init__(self, storage: Any, plugin: Any = None, namespace: str = "") -> None:
        self._storage = storage
        self._plugin = plugin
        self.fully_qualified_namespace = namespace or "mock.servicebus.windows.net"

    def get_queue_sender(self, queue_name: str, **_: Any) -> _MockServiceBusSender:
        return _MockServiceBusSender(queue_name, self._storage, self._plugin)

    def get_queue_receiver(self, queue_name: str, max_wait_time: Any = None, *, sub_queue: Any = None,
                           **kwargs: Any) -> _MockServiceBusReceiver:
        return _MockServiceBusReceiver(_sub_queue(queue_name, sub_queue), self._storage, max_wait_time,
                                       self._plugin, **kwargs)

    def get_topic_sender(self, topic_name: str, **_: Any) -> _MockServiceBusSender:
        return _MockServiceBusSender(topic_name, self._storage, self._plugin, topic=True)

    def get_subscription_receiver(self, topic_name: str, subscription_name: str, max_wait_time: Any = None, *,
                                  sub_queue: Any = None, **kwargs: Any) -> _MockServiceBusReceiver:
        _register_subscription(self._storage, topic_name, subscription_name)
        entity = _sub_queue(f"{topic_name}/subscriptions/{subscription_name}", sub_queue)
        return _MockServiceBusReceiver(entity, self._storage, max_wait_time, self._plugin, **kwargs)

    def close(self) -> None:
        pass


def _sub_queue(entity: str, sub_queue: Any) -> str:
    kind = str(getattr(sub_queue, "value", sub_queue) or "").lower()
    if "transfer" in kind:
        return entity + "/$transfer" + _DEAD_LETTER
    if "dead" in kind:
        return entity + _DEAD_LETTER
    return entity


# ---------------------------------------------------------------------------
# REST (HTTP) API – ``https://<ns>.servicebus.windows.net/<queue>/messages``
# ---------------------------------------------------------------------------

def handle_servicebus(
    sm: "StorageManager",
    parsed: dict,
    request: Any,
    method: str,
    url: str,
    default_responses: dict,
) -> Optional[FakeAzureResponse]:
    from mockmesh.interceptors.azure.utils import _get_body

    entity = _Entity(sm, parsed["container"])
    tpl    = default_responses.get("servicebus", {})

    if method == "POST" and "messages" in url:
        raw = _get_body(request) or b""
        rec = _record(raw)
        entity.add([rec])
        status = tpl.get("POST", {}).get("status", 201)
        return FakeAzureResponse(status, {"Location": f"/{entity.name}/messages/{rec['MessageId']}"}, b"")

    if method in ("GET", "DELETE") and "messages" in url:
        available = entity.available()
        if available:
            key, rec = available[0]
            if method == "DELETE":  # receive-and-delete
                entity.put(key, {**rec, "status": "completed"})
            else:
                entity.put(key, {**rec, "status": "locked", "LockedUntil": _iso(_now() + LOCK_DURATION),
                                 "DeliveryCount": rec.get("DeliveryCount", 0) + 1})
            broker = {**dict(tpl.get("broker_properties_template", {})),
                      "MessageId": rec.get("MessageId", key), "SequenceNumber": rec.get("SequenceNumber", 0),
                      "LockToken": str(uuid.uuid4())}
            status = tpl.get("GET", {}).get("status", 200)
            return FakeAzureResponse(status, {"BrokerProperties": json.dumps(broker)}, _stored_body(rec))
        status = tpl.get("NO_MESSAGE", {}).get("status", 204)
        return FakeAzureResponse(status, {}, b"")

    return None
