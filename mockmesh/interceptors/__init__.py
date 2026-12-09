"""Built-in interceptors. Imported lazily so a missing SDK only disables its own provider."""
from __future__ import annotations

import importlib
from typing import Any

_EXPORTS = {
    "HttpInterceptor": "mockmesh.interceptors.http",
    "AwsInterceptor": "mockmesh.interceptors.aws",
    "AzureInterceptor": "mockmesh.interceptors.azure",
    "GcpInterceptor": "mockmesh.interceptors.gcp",
    "KafkaInterceptor": "mockmesh.interceptors.streaming",
    "RabbitMQInterceptor": "mockmesh.interceptors.streaming",
    "SqlInterceptor": "mockmesh.interceptors.sql",
    "MongoDBInterceptor": "mockmesh.interceptors.nosql",
    "RedisInterceptor": "mockmesh.interceptors.nosql",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name in _EXPORTS:
        return getattr(importlib.import_module(_EXPORTS[name]), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
