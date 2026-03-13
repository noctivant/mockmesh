"""
mockmesh.interceptors.kafka
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Intercepts Kafka producer and consumer calls for both popular Python clients:

* **confluent-kafka** (``confluent_kafka.Producer`` / ``Consumer``)
* **kafka-python**    (``kafka.KafkaProducer`` / ``KafkaConsumer``)

Strategy
--------
Instead of patching the low-level socket layer (fragile, version-sensitive),
we replace the *public client classes* with mock substitutes that:

1. Accept the same constructor arguments so application code sees no diff.
2. Delegate every produce/consume call to the
   :class:`~mockmesh.response.engine.ResponseEngine`.
3. Invoke delivery callbacks (when provided) synchronously so fire-and-forget
   producers still get their confirmation callbacks.
"""

from __future__ import annotations

import json
from pathlib import Path
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Optional

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.loader import load_json, merge_override
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.kafka")


# ---------------------------------------------------------------------------
# Default Kafka responses — loaded from JSON, user-overridable
# ---------------------------------------------------------------------------

_DEFAULTS_JSON = Path(__file__).parent.parent / "defaults" / "kafka.json"

_KAFKA_RULES: list = load_json(_DEFAULTS_JSON, "rules")


def _reload_kafka_rules(override_path=None) -> list:
    """Reload built-in Kafka rules and prepend an optional user override."""
    base = load_json(_DEFAULTS_JSON, "rules")
    return merge_override(base, override_path, "rules")  # type: ignore[return-value]


def _match_kafka_rule(topic: str) -> dict:
    """Return the first matching rule dict for the given topic."""
    for rule in _KAFKA_RULES:
        t = rule.get("match", {}).get("topic", "*")
        if t in ("*", topic):
            return rule
    return {}


# ---------------------------------------------------------------------------
# Mock Confluent Kafka objects
# ---------------------------------------------------------------------------


class _MockConfluentMessage:
    """Simulates a ``confluent_kafka.Message``."""

    def __init__(self, topic: str, value: Any, offset: int = 0, partition: int = 0) -> None:
        self._topic = topic
        self._value = value if isinstance(value, bytes) else str(value).encode()
        self._offset = offset
        self._partition = partition
        self._error = None
        self._key = b"mock-key"

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes:
        return self._value

    def key(self) -> bytes:
        return self._key

    def offset(self) -> int:
        return self._offset

    def partition(self) -> int:
        return self._partition

    def error(self) -> None:
        return None


class _MockConfluentProducer:
    def __init__(self, config: dict, response_engine: "ResponseEngine", **kwargs: Any) -> None:
        self._re = response_engine
        self._config = config

    def produce(
        self,
        topic: str,
        value: Any = None,
        key: Any = None,
        callback: Optional[Callable] = None,
        **kwargs: Any,
    ) -> None:
        rule = _match_kafka_rule(topic)
        pr = rule.get("produce_response", {"error": None, "offset": 0, "partition": 0})
        _log.info(
            "Intercepted Kafka produce (confluent)",
            extra={"mm_topic": topic, "mm_offset": pr.get("offset")},
        )
        if callback:
            msg = _MockConfluentMessage(topic, value or b"", pr.get("offset", 0), pr.get("partition", 0))
            callback(pr.get("error"), msg)

    def flush(self, timeout: float = -1) -> int:
        return 0

    def poll(self, timeout: float = 0) -> int:
        return 0


class _MockConfluentConsumer:
    def __init__(self, config: dict, response_engine: "ResponseEngine", **kwargs: Any) -> None:
        self._re = response_engine
        self._topics: list[str] = []
        self._running = True

    def subscribe(self, topics: list[str], **kwargs: Any) -> None:
        self._topics = list(topics)

    def poll(self, timeout: float = 1.0) -> Optional[_MockConfluentMessage]:
        if not self._topics:
            return None
        topic = self._topics[0]
        rule = _match_kafka_rule(topic)
        cr = rule.get("consume_response", {})
        if not cr:
            return None
        _log.info("Intercepted Kafka poll (confluent)", extra={"mm_topic": topic})
        return _MockConfluentMessage(
            topic=cr.get("topic", topic),
            value=cr.get("value", "{}").encode(),
            offset=cr.get("offset", 0),
            partition=cr.get("partition", 0),
        )

    def commit(self, **kwargs: Any) -> None:
        pass

    def close(self) -> None:
        self._running = False


# ---------------------------------------------------------------------------
# Mock kafka-python objects
# ---------------------------------------------------------------------------


class _MockKafkaProducer:
    def __init__(self, response_engine: "ResponseEngine", **kwargs: Any) -> None:
        self._re = response_engine

    class _FutureResult:
        def __init__(self, topic: str, offset: int = 0, partition: int = 0):
            self.topic = topic
            self.offset = offset
            self.partition = partition

    class _FakeFuture:
        def __init__(self, result: Any) -> None:
            self._result = result

        def get(self, timeout: Optional[float] = None) -> Any:
            return self._result

    def send(self, topic: str, value: Any = None, key: Any = None, **kwargs: Any) -> Any:
        rule = _match_kafka_rule(topic)
        pr = rule.get("produce_response", {"offset": 0, "partition": 0})
        _log.info(
            "Intercepted Kafka send (kafka-python)",
            extra={"mm_topic": topic},
        )
        result = self._FutureResult(topic, pr.get("offset", 0), pr.get("partition", 0))
        return self._FakeFuture(result)

    def flush(self, timeout: Optional[float] = None) -> None:
        pass

    def close(self, timeout: Optional[float] = None) -> None:
        pass


class _MockKafkaConsumer:
    def __init__(self, *topics: str, response_engine: "ResponseEngine", **kwargs: Any) -> None:
        self._re = response_engine
        self._topics = list(topics)

    def __iter__(self):
        for topic in self._topics:
            rule = _match_kafka_rule(topic)
            cr = rule.get("consume_response", {})
            if cr:
                yield _MockKafkaRecord(
                    topic=cr.get("topic", topic),
                    value=cr.get("value", "{}"),
                    offset=cr.get("offset", 0),
                    partition=cr.get("partition", 0),
                )

    def close(self) -> None:
        pass


class _MockKafkaRecord:
    def __init__(self, topic: str, value: Any, offset: int, partition: int) -> None:
        self.topic = topic
        self.value = value.encode() if isinstance(value, str) else value
        self.offset = offset
        self.partition = partition
        self.key = b"mock-key"


# ---------------------------------------------------------------------------
# Interceptor plugin
# ---------------------------------------------------------------------------


class KafkaInterceptor(BasePlugin):
    """Replaces confluent-kafka and kafka-python client classes with mocks."""

    name = "kafka"

    def __init__(self, response_engine: "ResponseEngine") -> None:
        super().__init__(response_engine)
        self._originals: dict[str, Any] = {}

    def activate(self, config: dict, storage=None,
                 kafka_responses: str = None, **_) -> None:
        """Activate the Kafka interceptor.

        Parameters
        ----------
        kafka_responses:
            Optional path to a JSON file with custom topic rules.
            Rules in this file are prepended (higher priority) before built-ins.
        """
        global _KAFKA_RULES
        _KAFKA_RULES = _reload_kafka_rules(kafka_responses)
        self._patch_confluent()
        self._patch_kafka_python()
        self._active = True
        _log.info("Kafka interceptor activated")

    def deactivate(self) -> None:
        if not self._active:
            return
        for key, original in self._originals.items():
            module_path, attr = key.rsplit(".", 1)
            try:
                import importlib

                mod = importlib.import_module(module_path)
                setattr(mod, attr, original)
            except Exception:
                pass
        self._originals.clear()
        self._active = False
        _log.info("Kafka interceptor deactivated")

    def _patch_confluent(self) -> None:
        try:
            import confluent_kafka  # type: ignore

            re = self.response_engine

            class _Producer(_MockConfluentProducer):
                def __init__(self, conf: dict, **kwargs: Any):
                    super().__init__(conf, re, **kwargs)

            class _Consumer(_MockConfluentConsumer):
                def __init__(self, conf: dict, **kwargs: Any):
                    super().__init__(conf, re, **kwargs)

            self._originals["confluent_kafka.Producer"] = confluent_kafka.Producer
            self._originals["confluent_kafka.Consumer"] = confluent_kafka.Consumer
            confluent_kafka.Producer = _Producer  # type: ignore
            confluent_kafka.Consumer = _Consumer  # type: ignore
            _log.debug("Patched confluent_kafka.Producer / Consumer")
        except ImportError:
            _log.debug("confluent-kafka not installed – skipping")

    def _patch_kafka_python(self) -> None:
        try:
            import kafka  # type: ignore

            re = self.response_engine

            class _KProducer(_MockKafkaProducer):
                def __init__(self, **kwargs: Any):
                    super().__init__(re, **kwargs)

            class _KConsumer(_MockKafkaConsumer):
                def __init__(self, *topics: str, **kwargs: Any):
                    super().__init__(*topics, response_engine=re, **kwargs)

            self._originals["kafka.KafkaProducer"] = kafka.KafkaProducer
            self._originals["kafka.KafkaConsumer"] = kafka.KafkaConsumer
            kafka.KafkaProducer = _KProducer  # type: ignore
            kafka.KafkaConsumer = _KConsumer  # type: ignore
            _log.debug("Patched kafka.KafkaProducer / KafkaConsumer")
        except ImportError:
            _log.debug("kafka-python not installed – skipping")
