"""A tiny message log shared by the Kafka and RabbitMQ interceptors.

Messages are appended per channel (Kafka topic / RabbitMQ queue) and read
back by consumer *groups*, each with its own position. They are kept in the
workspace storage (so ``mockmesh.reset()`` clears them) or in memory when no
storage is available.

Which message a consumer receives is decided by :func:`next_message`:

1. a ``consume`` response from a **user** rule (config file / responses
   folder) – returned on every read, as configured;
2. otherwise the next message actually produced to the channel;
3. otherwise, only for channels that never received a message, the
   ``consume`` sample from the built-in defaults.
"""
from __future__ import annotations

import base64
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from mockmesh.core.call import annotate

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager


def to_bytes(value: Any) -> Optional[bytes]:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    import json

    if isinstance(value, (dict, list)):
        return json.dumps(value).encode("utf-8")
    return str(value).encode("utf-8")


def _b64(data: Optional[bytes]) -> Optional[str]:
    return None if data is None else base64.b64encode(data).decode("ascii")


def _unb64(text: Optional[str]) -> Optional[bytes]:
    return None if text is None else base64.b64decode(text)


class Broker:
    def __init__(self, namespace: str, storage: Optional["StorageManager"] = None) -> None:
        self.namespace = namespace
        self.storage = storage
        self._lock = threading.RLock()
        self._memory: Dict[str, List[dict]] = {}
        self._positions: Dict[str, int] = {}

    # -- persistence ---------------------------------------------------------

    @property
    def _persistent(self) -> bool:
        return self.storage is not None and self.storage.ready

    def _col(self, channel: str) -> str:
        return f"{self.namespace}_{channel}"

    def _records(self, channel: str) -> List[dict]:
        if self._persistent:
            return [r["value"] for r in sorted(self.storage.nosql.list(self._col(channel)),  # type: ignore[union-attr]
                                               key=lambda r: r["key"])]
        return list(self._memory.get(channel, []))

    def _position(self, group: str, channel: str) -> int:
        key = f"{group}|{channel}"
        if self._persistent:
            entry = self.storage.nosql.get(f"{self.namespace}__offsets", key)  # type: ignore[union-attr]
            return int(entry["offset"]) if entry else 0
        return self._positions.get(key, 0)

    def _set_position(self, group: str, channel: str, offset: int) -> None:
        key = f"{group}|{channel}"
        if self._persistent:
            self.storage.nosql.put(f"{self.namespace}__offsets", key, {"offset": offset})  # type: ignore[union-attr]
        else:
            self._positions[key] = offset

    # -- API -------------------------------------------------------------

    def publish(self, channel: str, value: Any, key: Any = None,
                headers: Optional[List[Tuple[str, Any]]] = None, **meta: Any) -> dict:
        with self._lock:
            offset = len(self._records(channel))
            record = {
                "offset": offset,
                "value": _b64(to_bytes(value)),
                "key": _b64(to_bytes(key)),
                "headers": [[k, _b64(to_bytes(v))] for k, v in (headers or [])],
                "timestamp": int(time.time() * 1000),
                **meta,
            }
            if self._persistent:
                self.storage.nosql.put(self._col(channel), f"{offset:012d}", record)  # type: ignore[union-attr]
            else:
                self._memory.setdefault(channel, []).append(record)
            return self._decode(channel, record)

    def has_history(self, channel: str) -> bool:
        return bool(self._records(channel))

    def pending(self, channel: str, group: str) -> int:
        return max(0, len(self._records(channel)) - self._position(group, channel))

    def next(self, channel: str, group: str) -> Optional[dict]:
        with self._lock:
            records = self._records(channel)
            pos = self._position(group, channel)
            if pos >= len(records):
                return None
            self._set_position(group, channel, pos + 1)
            return self._decode(channel, records[pos])

    def seek(self, channel: str, group: str, offset: int = 0) -> None:
        self._set_position(group, channel, offset)

    def skip_to_end(self, channel: str, group: str) -> None:
        self._set_position(group, channel, len(self._records(channel)))

    def reset(self) -> None:
        with self._lock:
            self._memory.clear()
            self._positions.clear()

    @staticmethod
    def _decode(channel: str, record: dict) -> dict:
        return {
            **record,
            "channel": channel,
            "value": _unb64(record.get("value")),
            "key": _unb64(record.get("key")),
            "headers": [(k, _unb64(v)) for k, v in record.get("headers") or []],
            "canned": False,
        }


def rule_part(rule: dict, part: str) -> dict:
    """``rule["response"][part]``, accepting the legacy ``<part>_response`` key."""
    return (rule.get("response") or {}).get(part) or rule.get(f"{part}_response") or {}


def next_message(broker: Broker, channel: str, group: str, rule: dict,
                 canned: Callable[[dict], dict]) -> Optional[dict]:
    consume = rule_part(rule, "consume") if rule else {}
    if consume and rule.get("_tier") == "user":
        annotate(source="rule")
        return canned(consume)
    message = broker.next(channel, group)
    if message is not None:
        annotate(source="state")
        return message
    if consume and not broker.has_history(channel):
        annotate(source="default")
        return canned(consume)
    return None
