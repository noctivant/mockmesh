"""``ServiceBusAdministrationClient`` (sync and aio) for the in-process Service Bus.

Queues, topics, subscriptions and rules are created, read, listed and deleted
in the workspace; runtime properties report live message counts; subscription
rules (``SqlRuleFilter`` / ``CorrelationRuleFilter`` / ``TrueRuleFilter``)
decide which topic messages a subscription receives. Every call goes through
the pipeline as ``servicebus.admin.<method>`` (e.g. ``register_handler("azure",
"servicebus.admin.get_queue_runtime_properties", fn)``).
"""
from __future__ import annotations

import functools
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from mockmesh.core.errors import mark_service_error
from mockmesh.interceptors.azure.servicebus import (
    _CORRELATION,
    _DEAD_LETTER,
    _TOPICS,
    _Entity,
    _jsonable,
)
from mockmesh.interceptors.azure.utils import _CtxMixin, amqp_call

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_QUEUES = "sb__queues"
_DEFAULT_RULE = {"$Default": {"sql": "1=1"}}


class Properties(SimpleNamespace):
    """Entity, runtime and rule properties – attribute access like the SDK models."""


def _error(kind: str, message: str) -> Exception:
    from azure.core import exceptions

    return mark_service_error(getattr(exceptions, kind)(message))


def _counts(sm: "StorageManager", entity: str) -> Dict[str, int]:
    statuses = [rec.get("status") for _, rec in _Entity(sm, entity).records()]
    active = sum(s in ("queued", "locked") for s in statuses)
    scheduled = statuses.count("scheduled")
    dead = len(_Entity(sm, entity + _DEAD_LETTER).records())
    return {"active_message_count": active, "scheduled_message_count": scheduled, "dead_letter_message_count": dead,
            "transfer_message_count": 0, "transfer_dead_letter_message_count": 0,
            "total_message_count": active + scheduled + dead}


def _filter_spec(rule_filter: Any) -> Dict[str, Any]:
    if rule_filter is None or hasattr(rule_filter, "sql_expression"):  # Sql / True / False filters
        return {"sql": getattr(rule_filter, "sql_expression", "1=1")}
    return {"correlation": {key: getattr(rule_filter, attr) for attr, key in _CORRELATION
                            if getattr(rule_filter, attr, None) is not None},
            "properties": _jsonable(dict(getattr(rule_filter, "properties", None) or {}))}


def _sdk_filter(spec: Dict[str, Any]) -> Any:
    from azure.servicebus.management import CorrelationRuleFilter, SqlRuleFilter

    if "sql" in spec:
        return SqlRuleFilter(spec["sql"])
    keys = {key: attr for attr, key in _CORRELATION}
    return CorrelationRuleFilter(properties=spec.get("properties") or None,
                                 **{keys[k]: v for k, v in spec.get("correlation", {}).items()})


class _MockServiceBusAdministrationClient(_CtxMixin):
    _plugin: Any = None

    def __init__(self, storage: "StorageManager", plugin: Any = None) -> None:
        self._sm = storage
        self._plugin = plugin

    # -- storage helpers --------------------------------------------------------

    def _topic(self, name: str, required: bool = True) -> Optional[dict]:
        info = self._sm.nosql.get(_TOPICS, name)
        if info is None and required:
            raise _error("ResourceNotFoundError", f"Topic '{name}' not found")
        return info

    def _subscription(self, topic: str, name: str) -> dict:
        info = self._topic(topic)
        if name not in info.get("subscriptions", []):
            raise _error("ResourceNotFoundError", f"Subscription '{topic}/{name}' not found")
        return info

    def _create(self, collection: str, name: str, value: dict) -> None:
        if self._sm.nosql.get(collection, name) is not None:
            raise _error("ResourceExistsError", f"Entity '{name}' already exists")
        self._sm.nosql.put(collection, name, value)

    # -- queues --------------------------------------------------------------------

    def create_queue(self, queue_name: str, **options: Any) -> Properties:
        self._create(_QUEUES, queue_name, {"options": _jsonable(options)})
        return self._queue(queue_name)

    def _queue(self, queue_name: str) -> Properties:
        record = self._sm.nosql.get(_QUEUES, queue_name)
        if record is None:
            raise _error("ResourceNotFoundError", f"Queue '{queue_name}' not found")
        return Properties(name=queue_name, **record["options"])

    def get_queue(self, queue_name: str, **_: Any) -> Properties:
        return self._queue(queue_name)

    def get_queue_runtime_properties(self, queue_name: str, **_: Any) -> Properties:
        self._queue(queue_name)
        return Properties(name=queue_name, **_counts(self._sm, queue_name))

    def list_queues(self, **_: Any) -> List[Properties]:
        return [self._queue(r["key"]) for r in self._sm.nosql.list(_QUEUES)]

    def list_queues_runtime_properties(self, **_: Any) -> List[Properties]:
        return [Properties(name=r["key"], **_counts(self._sm, r["key"])) for r in self._sm.nosql.list(_QUEUES)]

    def update_queue(self, queue: Any, **options: Any) -> None:
        name = getattr(queue, "name", queue)
        self._queue(name)
        merged = {k: v for k, v in {**vars(queue), **options}.items() if k != "name"}
        self._sm.nosql.put(_QUEUES, name, {"options": _jsonable(merged)})

    def delete_queue(self, queue_name: str, **_: Any) -> None:
        self._queue(queue_name)
        self._sm.nosql.delete(_QUEUES, queue_name)

    # -- topics and subscriptions ---------------------------------------------------

    def create_topic(self, topic_name: str, **options: Any) -> Properties:
        existing = self._topic(topic_name, required=False)
        if existing is not None and existing.get("created"):
            raise _error("ResourceExistsError", f"Topic '{topic_name}' already exists")
        self._sm.nosql.put(_TOPICS, topic_name, {**(existing or {"subscriptions": []}), "created": True,
                                                  "options": _jsonable(options)})
        return Properties(name=topic_name, **_jsonable(options))

    def get_topic(self, topic_name: str, **_: Any) -> Properties:
        return Properties(name=topic_name, **self._topic(topic_name).get("options", {}))

    def get_topic_runtime_properties(self, topic_name: str, **_: Any) -> Properties:
        info = self._topic(topic_name)
        return Properties(name=topic_name, subscription_count=len(info.get("subscriptions", [])),
                          scheduled_message_count=0)

    def list_topics(self, **_: Any) -> List[Properties]:
        return [Properties(name=r["key"], **r["value"].get("options", {})) for r in self._sm.nosql.list(_TOPICS)]

    def delete_topic(self, topic_name: str, **_: Any) -> None:
        self._topic(topic_name)
        self._sm.nosql.delete(_TOPICS, topic_name)

    def create_subscription(self, topic_name: str, subscription_name: str, **options: Any) -> Properties:
        info = self._topic(topic_name)
        if subscription_name in info["subscriptions"]:
            raise _error("ResourceExistsError", f"Subscription '{subscription_name}' already exists")
        info["subscriptions"].append(subscription_name)
        info.setdefault("rules", {})[subscription_name] = dict(_DEFAULT_RULE)
        info.setdefault("subscription_options", {})[subscription_name] = _jsonable(options)
        self._sm.nosql.put(_TOPICS, topic_name, info)
        return Properties(name=subscription_name, topic_name=topic_name, **_jsonable(options))

    def get_subscription(self, topic_name: str, subscription_name: str, **_: Any) -> Properties:
        info = self._subscription(topic_name, subscription_name)
        return Properties(name=subscription_name, topic_name=topic_name,
                          **info.get("subscription_options", {}).get(subscription_name, {}))

    def get_subscription_runtime_properties(self, topic_name: str, subscription_name: str, **_: Any) -> Properties:
        self._subscription(topic_name, subscription_name)
        return Properties(name=subscription_name, topic_name=topic_name,
                          **_counts(self._sm, f"{topic_name}/subscriptions/{subscription_name}"))

    def list_subscriptions(self, topic_name: str, **_: Any) -> List[Properties]:
        return [Properties(name=name, topic_name=topic_name) for name in self._topic(topic_name)["subscriptions"]]

    def delete_subscription(self, topic_name: str, subscription_name: str, **_: Any) -> None:
        info = self._subscription(topic_name, subscription_name)
        info["subscriptions"].remove(subscription_name)
        info.get("rules", {}).pop(subscription_name, None)
        self._sm.nosql.put(_TOPICS, topic_name, info)

    # -- rules -------------------------------------------------------------------------

    def _rules(self, topic_name: str, subscription_name: str) -> tuple:
        info = self._subscription(topic_name, subscription_name)
        return info, info.setdefault("rules", {}).setdefault(subscription_name, dict(_DEFAULT_RULE))

    def create_rule(self, topic_name: str, subscription_name: str, rule_name: str, *, filter: Any = None,
                    **_: Any) -> Properties:
        info, rules = self._rules(topic_name, subscription_name)
        if rule_name in rules:
            raise _error("ResourceExistsError", f"Rule '{rule_name}' already exists")
        rules[rule_name] = _filter_spec(filter)
        self._sm.nosql.put(_TOPICS, topic_name, info)
        return Properties(name=rule_name, filter=_sdk_filter(rules[rule_name]), action=None)

    def get_rule(self, topic_name: str, subscription_name: str, rule_name: str, **_: Any) -> Properties:
        _, rules = self._rules(topic_name, subscription_name)
        if rule_name not in rules:
            raise _error("ResourceNotFoundError", f"Rule '{rule_name}' not found")
        return Properties(name=rule_name, filter=_sdk_filter(rules[rule_name]), action=None)

    def list_rules(self, topic_name: str, subscription_name: str, **_: Any) -> List[Properties]:
        _, rules = self._rules(topic_name, subscription_name)
        return [Properties(name=name, filter=_sdk_filter(spec), action=None) for name, spec in rules.items()]

    def delete_rule(self, topic_name: str, subscription_name: str, rule_name: str, **_: Any) -> None:
        info, rules = self._rules(topic_name, subscription_name)
        if rules.pop(rule_name, None) is None:
            raise _error("ResourceNotFoundError", f"Rule '{rule_name}' not found")
        self._sm.nosql.put(_TOPICS, topic_name, info)

    def get_namespace_properties(self, **_: Any) -> Properties:
        return Properties(name="mockmesh", namespace_type="Messaging", messaging_sku="Standard")

    def close(self) -> None:
        pass


def _admin_command(name: str, fn: Any) -> Any:
    @functools.wraps(fn)
    def wrapper(self: _MockServiceBusAdministrationClient, *args: Any, **kwargs: Any) -> Any:
        entity = "/".join(str(a) for a in args if isinstance(a, str)) or "namespace"
        return amqp_call(self._plugin, "servicebus", f"admin.{name}", entity, lambda: fn(self, *args, **kwargs),
                         kind="admin", context={"args": args, "kwargs": kwargs})
    return wrapper


for _name, _fn in list(vars(_MockServiceBusAdministrationClient).items()):
    if callable(_fn) and not _name.startswith("_") and _name != "close":
        setattr(_MockServiceBusAdministrationClient, _name, _admin_command(_name, _fn))

#: Methods whose result the aio client iterates with ``async for``.
ADMIN_PAGED = ("list_queues", "list_queues_runtime_properties", "list_topics", "list_subscriptions", "list_rules")
