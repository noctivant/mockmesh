"""
mockmesh.interceptors.rabbitmq
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Intercepts RabbitMQ client calls made through **pika**.

Pika is the most widely used Python AMQP client.  We replace
``pika.BlockingConnection`` with a mock substitute that:

* Accepts standard connection parameters without attempting a TCP handshake.
* Exposes a ``channel()`` method that returns a mock channel.
* Supports ``basic_publish``, ``basic_get``, ``basic_consume``,
  ``basic_ack``, ``queue_declare``, ``exchange_declare`` and
  ``start_consuming``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Optional

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.loader import load_json, merge_override
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.rabbitmq")


# ---------------------------------------------------------------------------
# Default RabbitMQ responses — loaded from JSON, user-overridable
# ---------------------------------------------------------------------------

_DEFAULTS_JSON = Path(__file__).parent.parent / "defaults" / "rabbitmq.json"

_RABBITMQ_RULES: list = load_json(_DEFAULTS_JSON, "rules")


def _reload_rabbitmq_rules(override_path=None) -> list:
    """Reload built-in RabbitMQ rules and prepend an optional user override."""
    base = load_json(_DEFAULTS_JSON, "rules")
    return merge_override(base, override_path, "rules")  # type: ignore[return-value]


def _match_rabbitmq_rule(queue: str = "", exchange: str = "") -> dict:
    """Return the first matching rule for the given queue + exchange."""
    for rule in _RABBITMQ_RULES:
        m = rule.get("match", {})
        if m.get("queue", "*") in ("*", queue) and m.get("exchange", "*") in ("*", exchange):
            return rule
    return {}


# ---------------------------------------------------------------------------
# Mock pika objects
# ---------------------------------------------------------------------------


class _MockMethod:
    """Minimal pika Method stand-in."""

    def __init__(self, delivery_tag: int = 1, routing_key: str = "", exchange: str = "") -> None:
        self.delivery_tag = delivery_tag
        self.routing_key = routing_key
        self.exchange = exchange
        self.redelivered = False


class _MockProperties:
    """Minimal pika BasicProperties stand-in."""

    def __init__(self) -> None:
        self.content_type = "application/json"
        self.delivery_mode = 1
        self.headers: dict = {}


class _MockChannel:
    def __init__(self, response_engine: "ResponseEngine") -> None:
        self._re = response_engine

    def queue_declare(self, queue: str = "", **kwargs: Any) -> Any:
        _log.debug("RabbitMQ mock: queue_declare", extra={"mm_queue": queue})

        class _DeclareOk:
            method = type("Method", (), {"queue": queue, "message_count": 0, "consumer_count": 0})()

        return _DeclareOk()

    def exchange_declare(self, exchange: str = "", exchange_type: str = "direct", **kwargs: Any) -> None:
        _log.debug("RabbitMQ mock: exchange_declare", extra={"mm_exchange": exchange})

    def queue_bind(self, queue: str = "", exchange: str = "", routing_key: str = "", **kwargs: Any) -> None:
        _log.debug("RabbitMQ mock: queue_bind")

    def basic_publish(
        self,
        exchange: str = "",
        routing_key: str = "",
        body: Any = "",
        properties: Any = None,
        mandatory: bool = False,
    ) -> None:
        rule = _match_rabbitmq_rule(queue=routing_key, exchange=exchange)
        pr = rule.get("publish_response", {"delivery_tag": 1})
        _log.info(
            "Intercepted RabbitMQ publish",
            extra={
                "mm_exchange": exchange,
                "mm_routing_key": routing_key,
                "mm_delivery_tag": pr.get("delivery_tag"),
            },
        )

    def basic_get(
        self, queue: str = "", auto_ack: bool = False
    ) -> tuple[Optional[Any], Optional[Any], Optional[bytes]]:
        rule = _match_rabbitmq_rule(queue=queue)
        cr = rule.get("consume_response", {})
        if not cr:
            return None, None, None
        _log.info("Intercepted RabbitMQ basic_get", extra={"mm_queue": queue})
        method = _MockMethod(
            delivery_tag=cr.get("delivery_tag", 1),
            routing_key=cr.get("routing_key", ""),
            exchange=cr.get("exchange", ""),
        )
        body_str = cr.get("body", "{}")
        return method, _MockProperties(), body_str.encode()

    def basic_consume(
        self,
        queue: str = "",
        on_message_callback: Optional[Callable] = None,
        auto_ack: bool = False,
        **kwargs: Any,
    ) -> str:
        _log.debug("RabbitMQ mock: basic_consume registered", extra={"mm_queue": queue})
        self._pending_consume = (queue, on_message_callback)
        return "mock-consumer-tag"

    def start_consuming(self) -> None:
        """Deliver one mock message and return."""
        if not hasattr(self, "_pending_consume"):
            return
        queue, cb = self._pending_consume
        rule = _match_rabbitmq_rule(queue=queue)
        cr = rule.get("consume_response", {})
        if cb and cr:
            method = _MockMethod(
                delivery_tag=cr.get("delivery_tag", 1),
                routing_key=cr.get("routing_key", ""),
                exchange=cr.get("exchange", ""),
            )
            body = cr.get("body", "{}").encode()
            _log.info("Intercepted RabbitMQ start_consuming", extra={"mm_queue": queue})
            cb(self, method, _MockProperties(), body)

    def basic_ack(self, delivery_tag: int = 0, multiple: bool = False) -> None:
        _log.debug("RabbitMQ mock: basic_ack", extra={"mm_delivery_tag": delivery_tag})

    def basic_nack(self, delivery_tag: int = 0, requeue: bool = True, **kwargs: Any) -> None:
        _log.debug("RabbitMQ mock: basic_nack", extra={"mm_delivery_tag": delivery_tag})

    def close(self) -> None:
        pass

    @property
    def is_open(self) -> bool:
        return True


class _MockBlockingConnection:
    def __init__(self, parameters: Any = None, response_engine: "ResponseEngine" = None, **kwargs: Any) -> None:  # type: ignore
        self._re = response_engine
        _log.debug("RabbitMQ mock: BlockingConnection created (no TCP)")

    def channel(self) -> _MockChannel:
        return _MockChannel(self._re)

    def close(self) -> None:
        pass

    @property
    def is_open(self) -> bool:
        return True

    def __enter__(self) -> "_MockBlockingConnection":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Interceptor plugin
# ---------------------------------------------------------------------------


class RabbitMQInterceptor(BasePlugin):
    """Replaces pika.BlockingConnection with a mock."""

    name = "rabbitmq"

    def __init__(self, response_engine: "ResponseEngine") -> None:
        super().__init__(response_engine)
        self._original_connection: Any = None

    def activate(self, config: dict, storage=None,
                 rabbitmq_responses: str = None, **_) -> None:
        """Activate the RabbitMQ interceptor.

        Parameters
        ----------
        rabbitmq_responses:
            Optional path to a JSON file with custom queue/exchange rules.
            Rules in this file are prepended (higher priority) before built-ins.
        """
        global _RABBITMQ_RULES
        _RABBITMQ_RULES = _reload_rabbitmq_rules(rabbitmq_responses)

        try:
            import pika  # type: ignore
        except ImportError:
            _log.info("pika not installed – RabbitMQ interceptor skipped")
            return

        self._patch_pika()
        self._active = True
        _log.info("RabbitMQ interceptor activated")

    def deactivate(self) -> None:
        if not self._active:
            return
        self._unpatch_pika()
        self._active = False
        _log.info("RabbitMQ interceptor deactivated")

    def _patch_pika(self) -> None:
        import pika  # type: ignore

        re = self.response_engine
        self._original_connection = pika.BlockingConnection

        class _Connection(_MockBlockingConnection):
            def __init__(self, parameters: Any = None, **kwargs: Any) -> None:
                super().__init__(parameters=parameters, response_engine=re, **kwargs)

        pika.BlockingConnection = _Connection  # type: ignore
        _log.debug("Patched pika.BlockingConnection")

    def _unpatch_pika(self) -> None:
        if self._original_connection is None:
            return
        try:
            import pika  # type: ignore

            pika.BlockingConnection = self._original_connection
            self._original_connection = None
            _log.debug("Restored pika.BlockingConnection")
        except ImportError:
            pass
