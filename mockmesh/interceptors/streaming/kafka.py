"""Kafka interceptor for ``confluent_kafka`` and ``kafka-python``.

``Producer`` / ``Consumer`` (confluent) and ``KafkaProducer`` /
``KafkaConsumer`` (kafka-python) are replaced by in-process fakes backed by
:class:`~mockmesh.interceptors.streaming.broker.Broker`: messages you produce
can be consumed back (per ``group.id``), and ``kafka`` rules from the config
file, responses folder or built-in defaults supply canned messages.

Custom handlers: ``register_handler("kafka", "produce" | "consume", fn)`` or
``"produce:<topic>"`` / ``"consume:<topic>"``; context keys are ``topic``,
``value``, ``key``, ``headers`` (produce) and ``topic``, ``group`` (consume).

Note: only names looked up *after* ``mockmesh.initialize()`` are replaced –
import ``Producer`` inside your functions, or initialize MockMesh first.
"""
from __future__ import annotations

import collections
import importlib
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Tuple

from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.call import Call
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.streaming.broker import Broker, next_message, rule_part, to_bytes
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.kafka")

_DEFAULT_GROUP = "mockmesh"


# ---------------------------------------------------------------------------
# Message objects
# ---------------------------------------------------------------------------

class _MockConfluentMessage:
    """Duck-types ``confluent_kafka.Message``."""

    def __init__(self, record: dict) -> None:
        self._r = record

    def topic(self) -> str:
        return self._r["channel"]

    def value(self) -> Optional[bytes]:
        return self._r.get("value")

    def key(self) -> Optional[bytes]:
        return self._r.get("key")

    def offset(self) -> int:
        return int(self._r.get("offset", 0))

    def partition(self) -> int:
        return int(self._r.get("partition", 0))

    def headers(self) -> Optional[List[Tuple[str, bytes]]]:
        return self._r.get("headers") or None

    def timestamp(self) -> Tuple[int, int]:
        return (1, int(self._r.get("timestamp", 0)))  # TIMESTAMP_CREATE_TIME

    def error(self) -> None:
        return None

    def __len__(self) -> int:
        return len(self.value() or b"")

    def __repr__(self) -> str:  # pragma: no cover
        return f"<MockMessage topic={self.topic()!r} offset={self.offset()}>"


class _MockKafkaRecord:
    """Duck-types kafka-python's ``ConsumerRecord``."""

    def __init__(self, record: dict, key_deserializer: Optional[Callable] = None,
                 value_deserializer: Optional[Callable] = None) -> None:
        self.topic = record["channel"]
        self.partition = int(record.get("partition", 0))
        self.offset = int(record.get("offset", 0))
        self.timestamp = int(record.get("timestamp", 0))
        self.timestamp_type = 0
        self.headers = record.get("headers") or []
        key, value = record.get("key"), record.get("value")
        self.key = key_deserializer(key) if key_deserializer and key is not None else key
        self.value = value_deserializer(value) if value_deserializer and value is not None else value

    def __repr__(self) -> str:  # pragma: no cover
        return f"ConsumerRecord(topic={self.topic!r}, offset={self.offset}, value={self.value!r})"


class _RecordMetadata:
    def __init__(self, topic: str, partition: int, offset: int, timestamp: int) -> None:
        self.topic = topic
        self.partition = partition
        self.offset = offset
        self.timestamp = timestamp


class _FakeFuture:
    """Duck-types kafka-python's ``FutureRecordMetadata`` (always already resolved)."""

    def __init__(self, result: Any, error: Any = None) -> None:
        self._result, self._error = result, error
        self.is_done = True

    def get(self, timeout: Optional[float] = None) -> Any:
        if self._error:
            raise RuntimeError(f"Kafka mock produce error: {self._error}")
        return self._result

    def succeeded(self) -> bool:
        return not self._error

    def failed(self) -> bool:
        return bool(self._error)

    def add_callback(self, fn: Callable, *args: Any, **kwargs: Any) -> "_FakeFuture":
        if not self._error:
            fn(*args, self._result, **kwargs)
        return self

    def add_errback(self, fn: Callable, *args: Any, **kwargs: Any) -> "_FakeFuture":
        if self._error:
            fn(*args, RuntimeError(self._error), **kwargs)
        return self


def _topic_partition(topic: str, partition: int) -> Any:
    try:
        from kafka.structs import TopicPartition

        return TopicPartition(topic, partition)
    except ImportError:  # pragma: no cover
        return collections.namedtuple("TopicPartition", "topic partition")(topic, partition)


# ---------------------------------------------------------------------------
# Plugin
# ---------------------------------------------------------------------------

class KafkaInterceptor(BasePlugin):
    name = "kafka"
    rule_fields = MATCH_FIELDS["kafka"]

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)
        self.broker = Broker("kafka")

    def patch(self) -> None:
        self.broker = Broker("kafka", self.storage)
        patched = []
        for module_name, attrs in (("confluent_kafka", {"Producer": self._confluent_producer_cls(),
                                                         "Consumer": self._confluent_consumer_cls()}),
                                   ("kafka", {"KafkaProducer": self._kp_producer_cls(),
                                              "KafkaConsumer": self._kp_consumer_cls()})):
            try:
                module = importlib.import_module(module_name)
            except ImportError:
                continue
            for attr, replacement in attrs.items():
                self._patches.patch(module, attr, replacement)
                patched.append(f"{module_name}.{attr}")
        _log.info("Kafka interceptor activated", extra={"mm_patched": patched})

    def reset(self) -> None:
        self.broker.reset()

    # -- core operations (shared by both client libraries) -----------------

    def produce(self, topic: str, value: Any, key: Any = None,
                headers: Optional[List[Tuple[str, Any]]] = None, partition: Optional[int] = None) -> Tuple[Any, dict]:
        """Store a message; returns ``(error, record)``."""
        def _builtin() -> Tuple[Any, dict]:
            rule = self.response_engine.resolve_kafka(topic, operation="produce")
            produce = rule_part(rule, "produce")
            error = produce.get("error")
            part = partition if partition not in (None, -1) else int(produce.get("partition", 0))
            if error:
                return error, {"channel": topic, "value": to_bytes(value), "key": to_bytes(key),
                               "offset": -1, "partition": part, "headers": headers or []}
            return None, self.broker.publish(topic, value, key, headers, partition=part)

        call = Call(provider="kafka", operation="produce", service="kafka", target=topic, kind="producer",
                    fields={"topic": topic, "operation": "produce"}, params={"key": key, "value": value},
                    aliases=(f"produce:{topic}",))
        return self.intercept(
            "produce", _builtin,
            call=call,
            adapt=lambda r: _adapt_produce(r, topic, value, key),
            context={"topic": topic, "value": value, "key": key, "headers": headers},
            generic=(None, {"channel": topic, "value": to_bytes(value), "key": to_bytes(key), "offset": 0}),
        )

    def consume(self, topic: str, group: str) -> Optional[dict]:
        def _builtin() -> Optional[dict]:
            rule = self.response_engine.resolve_kafka(topic, operation="consume", group=group)
            wildcard = (rule.get("match") or {}).get("topic", "*") in ("*", None)
            return next_message(self.broker, topic, group, rule,
                                lambda c: _canned(c, topic if wildcard else c.get("topic", topic)))

        call = Call(provider="kafka", operation="consume", service="kafka", target=topic, kind="consumer",
                    fields={"topic": topic, "operation": "consume", "group": group},
                    aliases=(f"consume:{topic}",))
        return self.intercept(
            "consume", _builtin,
            call=call,
            adapt=lambda r: _adapt_consume(r, topic),
            context={"topic": topic, "group": group},
            record_when=lambda message: message is not None,  # empty polls are not recorded
        )

    # -- confluent_kafka ---------------------------------------------------

    def _confluent_producer_cls(self) -> type:
        plugin = self

        class Producer:
            def __init__(self, config: Optional[dict] = None, **kwargs: Any) -> None:
                self.config = {**(config or {}), **kwargs}

            def produce(self, topic: str, value: Any = None, key: Any = None, partition: int = -1,
                        on_delivery: Optional[Callable] = None, callback: Optional[Callable] = None,
                        timestamp: int = 0, headers: Any = None, **kwargs: Any) -> None:
                hdrs = list(headers.items()) if isinstance(headers, dict) else list(headers or [])
                error, record = plugin.produce(topic, value, key, hdrs, partition)
                cb = on_delivery or callback
                if cb:
                    cb(error, _MockConfluentMessage(record))

            def poll(self, timeout: Optional[float] = None) -> int:
                return 0

            def flush(self, timeout: Optional[float] = None) -> int:
                return 0

            def purge(self, *args: Any, **kwargs: Any) -> None:
                pass

            def __len__(self) -> int:
                return 0

            def init_transactions(self, *args: Any) -> None:
                pass

            def begin_transaction(self) -> None:
                pass

            def commit_transaction(self, *args: Any) -> None:
                pass

            def abort_transaction(self, *args: Any) -> None:
                pass

        return Producer

    def _confluent_consumer_cls(self) -> type:
        plugin = self

        class Consumer:
            def __init__(self, config: Optional[dict] = None, **kwargs: Any) -> None:
                self.config = {**(config or {}), **kwargs}
                self._group = self.config.get("group.id") or _DEFAULT_GROUP
                self._topics: List[str] = []
                self._next = 0
                self._closed = False

            def subscribe(self, topics: List[str], on_assign: Optional[Callable] = None, **kwargs: Any) -> None:
                self._topics = list(topics)
                if on_assign:
                    on_assign(self, [_topic_partition(t, 0) for t in self._topics])

            def assign(self, partitions: List[Any]) -> None:
                self._topics = [getattr(p, "topic", p) for p in partitions]

            def unsubscribe(self) -> None:
                self._topics = []

            def assignment(self) -> List[Any]:
                return [_topic_partition(t, 0) for t in self._topics]

            def poll(self, timeout: Optional[float] = None) -> Optional[_MockConfluentMessage]:
                if self._closed or not self._topics:
                    return None
                for i in range(len(self._topics)):
                    topic = self._topics[(self._next + i) % len(self._topics)]
                    record = plugin.consume(topic, self._group)
                    if record is not None:
                        self._next = (self._next + i + 1) % len(self._topics)
                        return _MockConfluentMessage(record)
                return None

            def consume(self, num_messages: int = 1, timeout: Optional[float] = None) -> List[_MockConfluentMessage]:
                out = []
                for _ in range(num_messages):
                    msg = self.poll(timeout)
                    if msg is None:
                        break
                    out.append(msg)
                    if msg._r.get("canned"):
                        break
                return out

            def commit(self, *args: Any, **kwargs: Any) -> None:
                return None

            def store_offsets(self, *args: Any, **kwargs: Any) -> None:
                return None

            def close(self) -> None:
                self._closed = True

        return Consumer

    # -- kafka-python ------------------------------------------------------

    def _kp_producer_cls(self) -> type:
        plugin = self

        class KafkaProducer:
            def __init__(self, **configs: Any) -> None:
                self.config = configs
                self._key_serializer = configs.get("key_serializer")
                self._value_serializer = configs.get("value_serializer")

            def send(self, topic: str, value: Any = None, key: Any = None, headers: Any = None,
                     partition: Optional[int] = None, timestamp_ms: Optional[int] = None) -> _FakeFuture:
                if self._value_serializer and value is not None:
                    value = self._value_serializer(value)
                if self._key_serializer and key is not None:
                    key = self._key_serializer(key)
                error, record = plugin.produce(topic, value, key, list(headers or []), partition)
                meta = _RecordMetadata(topic, int(record.get("partition", 0)), int(record.get("offset", 0)),
                                       int(record.get("timestamp", 0)))
                return _FakeFuture(meta, error)

            def partitions_for(self, topic: str) -> set:
                return {0}

            def flush(self, timeout: Optional[float] = None) -> None:
                pass

            def close(self, timeout: Optional[float] = None) -> None:
                pass

            def metrics(self, raw: bool = False) -> dict:
                return {}

        return KafkaProducer

    def _kp_consumer_cls(self) -> type:
        plugin = self

        class KafkaConsumer:
            def __init__(self, *topics: str, **configs: Any) -> None:
                self.config = configs
                self._group = configs.get("group_id") or _DEFAULT_GROUP
                self._topics: List[str] = list(topics)
                self._key_deserializer = configs.get("key_deserializer")
                self._value_deserializer = configs.get("value_deserializer")

            def subscribe(self, topics: Any = (), pattern: Optional[str] = None, listener: Any = None) -> None:
                self._topics = list(topics)

            def subscription(self) -> set:
                return set(self._topics)

            def topics(self) -> set:
                return set(self._topics)

            def assignment(self) -> set:
                return {_topic_partition(t, 0) for t in self._topics}

            def _drain(self, topic: str, limit: Optional[int] = None) -> Iterator[_MockKafkaRecord]:
                count = 0
                while limit is None or count < limit:
                    record = plugin.consume(topic, self._group)
                    if record is None:
                        return
                    count += 1
                    yield _MockKafkaRecord(record, self._key_deserializer, self._value_deserializer)
                    if record.get("canned"):
                        return  # canned samples are delivered once per iteration

            def __iter__(self) -> Iterator[_MockKafkaRecord]:
                for topic in list(self._topics):
                    yield from self._drain(topic)

            def poll(self, timeout_ms: int = 0, max_records: Optional[int] = None,
                     update_offsets: bool = True) -> Dict[Any, List[_MockKafkaRecord]]:
                out: Dict[Any, List[_MockKafkaRecord]] = {}
                remaining = max_records
                for topic in list(self._topics):
                    records = list(self._drain(topic, remaining))
                    if records:
                        out[_topic_partition(topic, records[0].partition)] = records
                        if remaining is not None:
                            remaining -= len(records)
                            if remaining <= 0:
                                break
                return out

            def seek_to_beginning(self, *partitions: Any) -> None:
                for t in [getattr(p, "topic", p) for p in partitions] or self._topics:
                    plugin.broker.seek(t, self._group, 0)

            def seek_to_end(self, *partitions: Any) -> None:
                for t in [getattr(p, "topic", p) for p in partitions] or self._topics:
                    plugin.broker.skip_to_end(t, self._group)

            def commit(self, *args: Any, **kwargs: Any) -> None:
                pass

            def unsubscribe(self) -> None:
                self._topics = []

            def close(self, autocommit: bool = True) -> None:
                pass

        return KafkaConsumer


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _canned(consume: dict, topic: str) -> dict:
    return {
        "channel": topic,
        "value": to_bytes(consume.get("value", "{}")),
        "key": to_bytes(consume.get("key", "mock-key")),
        "offset": int(consume.get("offset", 0)),
        "partition": int(consume.get("partition", 0)),
        "headers": [],
        "timestamp": 0,
        "canned": True,
    }


def _adapt_produce(result: Any, topic: str, value: Any, key: Any) -> Tuple[Any, dict]:
    if isinstance(result, tuple) and len(result) == 2:
        return result
    produce = result if isinstance(result, dict) else {}
    return produce.get("error"), {"channel": topic, "value": to_bytes(value), "key": to_bytes(key),
                                  "offset": int(produce.get("offset", 0)),
                                  "partition": int(produce.get("partition", 0)), "headers": []}


def _adapt_consume(result: Any, topic: str) -> dict:
    if isinstance(result, dict) and "value" in result:
        return {**_canned(result, topic), **{k: v for k, v in result.items() if k not in ("value", "key")},
                "value": to_bytes(result["value"]), "key": to_bytes(result.get("key"))}
    return {**_canned({"value": result}, topic), "canned": False}
