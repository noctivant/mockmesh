"""Imported lazily so a missing client library only disables its own provider."""
from __future__ import annotations

import importlib
from typing import Any

_EXPORTS = {
    "KafkaInterceptor": "mockmesh.interceptors.streaming.kafka",
    "RabbitMQInterceptor": "mockmesh.interceptors.streaming.rabbitmq",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name in _EXPORTS:
        return getattr(importlib.import_module(_EXPORTS[name]), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
