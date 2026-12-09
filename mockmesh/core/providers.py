"""Catalog of built-in providers.

This is the single place that knows, for every provider MockMesh supports:

* which importable packages signal that the provider is in use, and
* where its interceptor plugin lives.

Plugins are imported lazily, so a missing optional SDK never breaks
``import mockmesh`` or the activation of unrelated providers.
"""
from __future__ import annotations

import importlib
import importlib.util
from dataclasses import dataclass
from typing import Dict, List, Tuple


@dataclass(frozen=True)
class Provider:
    name: str
    sentinels: Tuple[str, ...]
    plugin_path: str  # "module:ClassName"

    def is_available(self) -> bool:
        return any(_importable(s) for s in self.sentinels)

    def load_plugin_class(self) -> type:
        module_name, class_name = self.plugin_path.split(":")
        return getattr(importlib.import_module(module_name), class_name)


# HTTP and GCP need no SDK: the universal HTTP layer always hooks the standard
# library (http.client / urllib), plus urllib3, requests and httpx when present,
# so their sentinel is a stdlib module and they are always available.
PROVIDERS: Tuple[Provider, ...] = (
    Provider("http", ("http.client",), "mockmesh.interceptors.http:HttpInterceptor"),
    Provider("gcp", ("http.client",), "mockmesh.interceptors.gcp:GcpInterceptor"),
    Provider("aws", ("botocore",), "mockmesh.interceptors.aws:AwsInterceptor"),
    Provider("azure", ("azure.core",), "mockmesh.interceptors.azure:AzureInterceptor"),
    Provider("kafka", ("confluent_kafka", "kafka"), "mockmesh.interceptors.streaming:KafkaInterceptor"),
    Provider("rabbitmq", ("pika",), "mockmesh.interceptors.streaming:RabbitMQInterceptor"),
    Provider(
        "sql",
        ("psycopg2", "psycopg", "pymysql", "mysql.connector", "asyncpg", "aiomysql"),
        "mockmesh.interceptors.sql:SqlInterceptor",
    ),
    Provider("mongodb", ("pymongo",), "mockmesh.interceptors.nosql:MongoDBInterceptor"),
    Provider("redis", ("redis",), "mockmesh.interceptors.nosql:RedisInterceptor"),
)

PROVIDERS_BY_NAME: Dict[str, Provider] = {p.name: p for p in PROVIDERS}

# Kept for backwards compatibility (was ``mockmesh.core.engine._PROVIDER_SENTINELS``).
PROVIDER_SENTINELS: Dict[str, List[str]] = {p.name: list(p.sentinels) for p in PROVIDERS}


def _importable(module: str) -> bool:
    try:
        return importlib.util.find_spec(module) is not None
    except (ImportError, ValueError):
        # find_spec("a.b") raises if the parent package "a" is missing.
        return False


def detect_available_providers() -> List[str]:
    """Names of providers whose client libraries are importable, in activation order."""
    return [p.name for p in PROVIDERS if p.is_available()]
