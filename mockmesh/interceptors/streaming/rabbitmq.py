"""RabbitMQ interceptor for ``pika.BlockingConnection``.

Connections and channels are in-process fakes backed by
:class:`~mockmesh.interceptors.streaming.broker.Broker`. Published messages
are routed like RabbitMQ does (default, ``direct``, ``fanout`` and ``topic``
exchanges with ``queue_bind``) and can be read back with ``basic_get``,
``consume()`` or ``basic_consume`` + ``start_consuming`` (which returns once
the queues are drained instead of blocking forever).

``rabbitmq`` rules supply canned ``consume`` messages (see the broker module
for priorities). Custom handlers: ``register_handler("rabbitmq",
"publish" | "consume", fn)`` or ``"publish:<exchange>/<routing_key>"`` /
``"consume:<queue>"``.
"""
from __future__ import annotations

import importlib
import re
import uuid
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Tuple

from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.call import Call
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.streaming.broker import Broker, next_message, rule_part, to_bytes
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.rabbitmq")

_QUEUE_GROUP = "__queue__"  # all consumers of a queue share one position (competing consumers)
_PROPERTY_FIELDS = ("content_type", "content_encoding", "headers", "delivery_mode", "priority",
                    "correlation_id", "reply_to", "expiration", "message_id", "timestamp", "type",
                    "user_id", "app_id")


def _topic_match(pattern: str, key: str) -> bool:
    regex = "^" + re.escape(pattern).replace(r"\#", ".*").replace(r"\*", "[^.]+") + "$"
    return re.match(regex, key) is not None or (pattern == "#")


def _properties(props: Optional[dict]) -> Any:
    import pika

    props = dict(props or {})
    props.setdefault("headers", {})
    return pika.BasicProperties(**{k: v for k, v in props.items() if k in _PROPERTY_FIELDS})


class RabbitMQInterceptor(BasePlugin):
    name = "rabbitmq"
    rule_fields = MATCH_FIELDS["rabbitmq"]

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)
        self.broker = Broker("rabbitmq")
        self.exchanges: Dict[str, str] = {}
        self.bindings: List[Tuple[str, str, str]] = []  # (queue, exchange, routing_key)

    def patch(self) -> None:
        self.broker = Broker("rabbitmq", self.storage)
        connection_cls = self._connection_cls()
        for module_name in ("pika", "pika.adapters", "pika.adapters.blocking_connection"):
            try:
                module = importlib.import_module(module_name)
            except ImportError:
                continue
            if hasattr(module, "BlockingConnection"):
                self._patches.patch(module, "BlockingConnection", connection_cls)
        _log.info("RabbitMQ interceptor activated")

    def reset(self) -> None:
        self.broker.reset()
        self.exchanges.clear()
        self.bindings.clear()

    # -- routing ------------------------------------------------------------

    def route(self, exchange: str, routing_key: str) -> List[str]:
        if not exchange:
            return [routing_key]
        kind = self.exchanges.get(exchange, "direct")
        queues = []
        for queue, ex, key in self.bindings:
            if ex != exchange:
                continue
            if kind == "fanout" or (kind == "topic" and _topic_match(key, routing_key)) \
                    or (kind in ("direct", "headers") and key == routing_key):
                if queue not in queues:
                    queues.append(queue)
        return queues

    def publish(self, exchange: str, routing_key: str, body: Any, properties: Any = None) -> List[str]:
        props = {f: getattr(properties, f) for f in _PROPERTY_FIELDS
                 if properties is not None and getattr(properties, f, None) is not None}

        def _builtin() -> List[str]:
            rule = self.response_engine.resolve_rabbitmq(queue=routing_key, exchange=exchange)
            rule_part(rule, "publish")  # publish responses carry no data the client sees
            queues = self.route(exchange, routing_key)
            for queue in queues:
                self.broker.publish(queue, body, exchange=exchange, routing_key=routing_key, properties=props)
            return queues

        call = Call(provider="rabbitmq", operation="publish", service="rabbitmq",
                    target=exchange or routing_key, kind="producer",
                    fields={"queue": routing_key, "exchange": exchange, "routing_key": routing_key},
                    params={"body": body}, aliases=(f"publish:{exchange}/{routing_key}", f"publish:{routing_key}"))
        queues = self.intercept(
            "publish", _builtin,
            call=call,
            context={"exchange": exchange, "routing_key": routing_key, "body": body, "properties": properties},
            generic=[],
        )
        _log.info("RabbitMQ publish", extra={"mm_exchange": exchange, "mm_routing_key": routing_key,
                                             "mm_queues": queues})
        return queues if isinstance(queues, list) else []

    def get(self, queue: str) -> Optional[dict]:
        def _builtin() -> Optional[dict]:
            rule = self.response_engine.resolve_rabbitmq(queue=queue)
            return next_message(self.broker, queue, _QUEUE_GROUP, rule, lambda c: _canned(c, queue))

        call = Call(provider="rabbitmq", operation="consume", service="rabbitmq", target=queue, kind="consumer",
                    fields={"queue": queue, "exchange": ""}, aliases=(f"consume:{queue}",))
        return self.intercept(
            "consume", _builtin,
            call=call,
            adapt=lambda r: _adapt_consume(r, queue),
            context={"queue": queue},
            record_when=lambda message: message is not None,  # empty polls are not recorded
        )

    # -- pika fakes -------------------------------------------------------------

    def _connection_cls(self) -> type:
        plugin = self

        class BlockingConnection:
            def __init__(self, parameters: Any = None, *args: Any, **kwargs: Any) -> None:
                self.parameters = parameters
                self._open = True
                self._channels: List[Any] = []

            def channel(self, channel_number: Optional[int] = None) -> "_Channel":
                ch = _Channel(plugin, channel_number or len(self._channels) + 1)
                self._channels.append(ch)
                return ch

            def process_data_events(self, time_limit: float = 0) -> None:
                pass

            def sleep(self, duration: float) -> None:
                pass

            def add_callback_threadsafe(self, callback: Callable[[], Any]) -> None:
                callback()

            def close(self, *args: Any, **kwargs: Any) -> None:
                self._open = False

            @property
            def is_open(self) -> bool:
                return self._open

            @property
            def is_closed(self) -> bool:
                return not self._open

            def __enter__(self) -> "BlockingConnection":
                return self

            def __exit__(self, *args: Any) -> None:
                self.close()

        return BlockingConnection


class _Frame:
    def __init__(self, **attrs: Any) -> None:
        self.method = type("Method", (), attrs)()


class _Channel:
    """Duck-types ``pika.adapters.blocking_connection.BlockingChannel``."""

    def __init__(self, plugin: RabbitMQInterceptor, number: int) -> None:
        self._plugin = plugin
        self.channel_number = number
        self._tag = 0
        self._unacked: Dict[int, dict] = {}
        self._consumers: Dict[str, Tuple[str, Callable[..., Any]]] = {}
        self._consuming = False
        self._open = True

    # -- topology ----------------------------------------------------------

    def queue_declare(self, queue: str = "", passive: bool = False, durable: bool = False,
                      exclusive: bool = False, auto_delete: bool = False, arguments: Any = None) -> Any:
        queue = queue or f"amq.gen-{uuid.uuid4().hex[:22]}"
        pending = self._plugin.broker.pending(queue, _QUEUE_GROUP)
        return _Frame(queue=queue, message_count=pending, consumer_count=0)

    def exchange_declare(self, exchange: str = "", exchange_type: Any = "direct", **kwargs: Any) -> Any:
        self._plugin.exchanges[exchange] = getattr(exchange_type, "value", exchange_type) or "direct"
        return _Frame()

    def exchange_delete(self, exchange: Optional[str] = None, **kwargs: Any) -> Any:
        self._plugin.exchanges.pop(exchange or "", None)
        return _Frame()

    def queue_bind(self, queue: str, exchange: str, routing_key: Optional[str] = None, arguments: Any = None) -> Any:
        binding = (queue, exchange, routing_key if routing_key is not None else queue)
        if binding not in self._plugin.bindings:
            self._plugin.bindings.append(binding)
        return _Frame()

    def queue_unbind(self, queue: str, exchange: Optional[str] = None, routing_key: Optional[str] = None,
                     arguments: Any = None) -> Any:
        self._plugin.bindings = [b for b in self._plugin.bindings
                                 if not (b[0] == queue and b[1] == exchange
                                         and (routing_key is None or b[2] == routing_key))]
        return _Frame()

    def queue_purge(self, queue: str) -> Any:
        count = self._plugin.broker.pending(queue, _QUEUE_GROUP)
        self._plugin.broker.skip_to_end(queue, _QUEUE_GROUP)
        return _Frame(message_count=count)

    def queue_delete(self, queue: str, if_unused: bool = False, if_empty: bool = False) -> Any:
        frame = self.queue_purge(queue)
        self._plugin.bindings = [b for b in self._plugin.bindings if b[0] != queue]
        return frame

    # -- publishing -------------------------------------------------------

    def basic_publish(self, exchange: str = "", routing_key: str = "", body: Any = b"",
                      properties: Any = None, mandatory: bool = False) -> None:
        self._plugin.publish(exchange, routing_key, body, properties)

    def confirm_delivery(self) -> None:
        pass

    # -- consuming --------------------------------------------------------

    def _deliver(self, queue: str) -> Optional[Tuple[dict, int]]:
        record = self._plugin.get(queue)
        if record is None:
            return None
        self._tag += 1
        self._unacked[self._tag] = record
        return record, self._tag

    def basic_get(self, queue: str = "", auto_ack: bool = False) -> Tuple[Any, Any, Optional[bytes]]:
        import pika.spec

        delivered = self._deliver(queue)
        if delivered is None:
            return None, None, None
        record, tag = delivered
        method = pika.spec.Basic.GetOk(
            delivery_tag=tag, redelivered=bool(record.get("redelivered")),
            exchange=record.get("exchange", ""), routing_key=record.get("routing_key", queue),
            message_count=self._plugin.broker.pending(queue, _QUEUE_GROUP),
        )
        return method, _properties(record.get("properties")), record.get("value") or b""

    def basic_consume(self, queue: str, on_message_callback: Callable[..., Any], auto_ack: bool = False,
                      exclusive: bool = False, consumer_tag: Optional[str] = None, arguments: Any = None) -> str:
        tag = consumer_tag or f"ctag-{uuid.uuid4().hex[:12]}"
        self._consumers[tag] = (queue, on_message_callback)
        return tag

    def basic_cancel(self, consumer_tag: str) -> List[Any]:
        self._consumers.pop(consumer_tag, None)
        return []

    def start_consuming(self) -> None:
        """Deliver every available message to the registered consumers, then return."""
        import pika.spec

        self._consuming = True
        canned_sent: set = set()
        for _ in range(100_000):  # safety net against consumers that re-publish forever
            progressed = False
            for ctag, (queue, callback) in list(self._consumers.items()):
                if not self._consuming:
                    return
                if ctag in canned_sent:
                    continue
                delivered = self._deliver(queue)
                if delivered is None:
                    continue
                record, tag = delivered
                if record.get("canned"):
                    canned_sent.add(ctag)
                method = pika.spec.Basic.Deliver(
                    consumer_tag=ctag, delivery_tag=tag, redelivered=bool(record.get("redelivered")),
                    exchange=record.get("exchange", ""), routing_key=record.get("routing_key", queue),
                )
                callback(self, method, _properties(record.get("properties")), record.get("value") or b"")
                progressed = True
            if not progressed:
                break
        self._consuming = False

    def stop_consuming(self, consumer_tag: Optional[str] = None) -> None:
        self._consuming = False

    def consume(self, queue: str, auto_ack: bool = False, exclusive: bool = False, arguments: Any = None,
                inactivity_timeout: Optional[float] = None) -> Iterator[Tuple[Any, Any, Optional[bytes]]]:
        """Yield available messages; with ``inactivity_timeout`` a final ``(None, None, None)`` signals idle."""
        import pika.spec

        while True:
            delivered = self._deliver(queue)
            if delivered is None:
                break
            record, tag = delivered
            method = pika.spec.Basic.Deliver(
                consumer_tag="ctag-generator", delivery_tag=tag, redelivered=bool(record.get("redelivered")),
                exchange=record.get("exchange", ""), routing_key=record.get("routing_key", queue),
            )
            yield method, _properties(record.get("properties")), record.get("value") or b""
            if record.get("canned"):
                break
        if inactivity_timeout is not None:
            yield None, None, None

    def cancel(self) -> int:
        return 0

    def basic_ack(self, delivery_tag: int = 0, multiple: bool = False) -> None:
        if multiple:
            for tag in [t for t in self._unacked if t <= delivery_tag]:
                self._unacked.pop(tag, None)
        else:
            self._unacked.pop(delivery_tag, None)

    def basic_nack(self, delivery_tag: int = 0, multiple: bool = False, requeue: bool = True) -> None:
        tags = [t for t in self._unacked if t <= delivery_tag] if multiple else [delivery_tag]
        for tag in tags:
            record = self._unacked.pop(tag, None)
            if record and requeue and not record.get("canned"):
                self._plugin.broker.publish(record["channel"], record.get("value"), exchange=record.get("exchange", ""),
                                            routing_key=record.get("routing_key", ""),
                                            properties=record.get("properties") or {}, redelivered=True)

    def basic_reject(self, delivery_tag: int = 0, requeue: bool = True) -> None:
        self.basic_nack(delivery_tag, requeue=requeue)

    def basic_recover(self, requeue: bool = True) -> None:
        for tag in list(self._unacked):
            self.basic_nack(tag, requeue=requeue)

    def basic_qos(self, prefetch_size: int = 0, prefetch_count: int = 0, global_qos: bool = False) -> None:
        pass

    def tx_select(self) -> None:
        pass

    def tx_commit(self) -> None:
        pass

    def tx_rollback(self) -> None:
        pass

    def close(self, *args: Any, **kwargs: Any) -> None:
        self._open = False

    @property
    def is_open(self) -> bool:
        return self._open

    @property
    def is_closed(self) -> bool:
        return not self._open

    def __enter__(self) -> "_Channel":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


def _canned(consume: dict, queue: str) -> dict:
    return {
        "channel": queue,
        "value": to_bytes(consume.get("body", "{}")),
        "exchange": consume.get("exchange", ""),
        "routing_key": consume.get("routing_key", queue),
        "redelivered": bool(consume.get("redelivered", False)),
        "properties": {"content_type": "application/json", "delivery_mode": 1},
        "canned": True,
    }


def _adapt_consume(result: Any, queue: str) -> dict:
    if isinstance(result, dict) and ("body" in result or "value" in result):
        body = result.get("body", result.get("value"))
        return {**_canned({**result, "body": body}, queue), "canned": False}
    return {**_canned({"body": result}, queue), "canned": False}
