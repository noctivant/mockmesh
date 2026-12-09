"""Azure interceptor.

* **HTTP services** (Blob, Queue, Table, Cosmos DB, Key Vault, App
  Configuration, ARM, auth) – the *real* SDK clients run unchanged; their
  requests are answered by wire-accurate emulators through the shared HTTP
  layer (:mod:`mockmesh.interceptors.transport`). A request is Azure's if its
  host is an Azure host or it was sent by an Azure SDK (``azsdk-python``
  user agent – covers Azurite-style local endpoints).
* **AMQP services** (Service Bus, Event Hubs) – these don't use HTTP, so
  creating a client (``ServiceBusClient(namespace, credential)`` or
  ``from_connection_string``, sync or ``.aio``) returns a client adapter whose
  operations go through the same pipeline.

The async SDK clients (``azure.*.aio``) send HTTP through aiohttp, which the
shared HTTP layer also hooks.
"""
from __future__ import annotations

import importlib
import re
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional
from urllib.parse import parse_qs, urlsplit

from mockmesh.config.loader import DEFAULTS_DIR, load_json
from mockmesh.config.validation import MATCH_FIELDS
from mockmesh.core.call import Reply, annotate
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.azure.appconfig import handle_appconfig
from mockmesh.interceptors.azure.blob import handle_blob
from mockmesh.interceptors.azure.cosmos import handle_cosmos
from mockmesh.interceptors.azure.eventhubs import (
    _MockAsyncEventHubConsumerClient,
    _MockAsyncEventHubProducerClient,
    _MockEventHubConsumerClient,
    _MockEventHubProducerClient,
    handle_eventhubs,
)
from mockmesh.interceptors.azure.keyvault import handle_keyvault
from mockmesh.interceptors.azure.servicebus import _MockServiceBusClient, handle_servicebus
from mockmesh.interceptors.azure.servicebus_admin import (
    ADMIN_PAGED,
    _MockServiceBusAdministrationClient,
)
from mockmesh.interceptors.azure.storage_queue import handle_storage_queue
from mockmesh.interceptors.azure.table import handle_table
from mockmesh.interceptors.common import AsyncAdapter, cloud_provider_for_url
from mockmesh.interceptors.http import http_call, reply_from_rule
from mockmesh.interceptors.transport import PASSTHROUGH, HttpRequest, transport
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.azure")

def _parse_azure_url(url: str) -> dict:
    out: dict = {"svc": "other", "container": "", "path": "", "url": url}

    if "blob.core.windows.net" in url:
        m = re.match(r"https://[^/]+\.blob\.core\.windows\.net/([^/?]+)(?:/([^?]*))?", url)
        out["svc"] = "blob"
        if m:
            out["container"] = m.group(1) or ""
            out["path"]      = (m.group(2) or "").rstrip("?")
        return out

    if "cosmos.azure.com" in url or "documents.azure.com" in url or ("/dbs/" in url and "colls" in url):
        out["svc"] = "cosmos"
        m = re.search(r"/colls/([^/]+)(?:/docs(?:/([^/?]*))?)?", url)
        if m:
            out["container"] = m.group(1) or ""
            out["path"]      = m.group(2) or ""
        return out

    if "database.windows.net" in url:
        out["svc"] = "sql"
        return out

    if "redis.cache.windows.net" in url:
        out["svc"] = "redis"
        return out

    if "servicebus.windows.net" in url and "eventhub" not in url.lower():
        out["svc"] = "servicebus"
        m = re.match(r"https://[^/]+\.servicebus\.windows\.net/([^/?]+)", url)
        if m:
            out["container"] = m.group(1) or ""
        return out

    if "servicebus.windows.net" in url and "eventhub" in url.lower():
        out["svc"] = "eventhubs"
        m = re.match(r"https://[^/]+\.servicebus\.windows\.net/([^/?]+)", url)
        if m:
            out["container"] = m.group(1) or ""
        return out

    if "queue.core.windows.net" in url:
        out["svc"] = "storage_queue"
        m = re.match(r"https://[^/]+\.queue\.core\.windows\.net/([^/?]+)", url)
        if m:
            out["container"] = m.group(1) or ""
        return out

    if "table.core.windows.net" in url or "table.cosmos.azure.com" in url:
        out["svc"] = "table"
        m = re.match(r"https://[^/]+\.(?:table\.core\.windows\.net|table\.cosmos\.azure\.com)/([^?(/]+)", url)
        if m:
            out["container"] = m.group(1) or ""
        return out

    if "azconfig.io" in url or "appconfig" in url.lower():
        out["svc"] = "appconfig"
        m = re.search(r"/kv/([^?/]*)", url)
        if m:
            out["container"] = m.group(1) or ""
        return out

    if "vault.azure.net" in url:
        out["svc"] = "keyvault"
        m = re.search(r"/secrets/([^/?/]+)(?:/([^/?]*))?", url)
        if m:
            out["container"] = m.group(1) or ""
            out["path"]      = m.group(2) or ""
        return out

    if "management.azure.com" in url or "management.core.windows.net" in url:
        out["svc"] = "arm"
        if "/managedClusters" in url:
            out["svc"] = "aks"
        elif "/containerGroups" in url:
            out["svc"] = "aci"
        elif "/containerApps" in url:
            out["svc"] = "containerapp"
        return out

    return out


def _is_auth_url(url: str, defaults: dict) -> bool:
    auth_hosts = defaults.get("_config", {}).get("auth", {}).get("hosts", [])
    return any(h in url for h in auth_hosts)


_AUTHORITY_ALIASES = ["login.microsoftonline.com", "login.windows.net", "login.microsoft.com", "sts.windows.net"]


def _mock_auth_response(url: str, method: str, defaults: dict) -> dict:
    """Answers for Microsoft Entra ID and the managed-identity (IMDS) endpoint.

    Each answer has the fields azure-identity / MSAL read: OpenID configuration
    with ``authorization_endpoint`` for the tenant asked for, the authority
    instance-discovery document, and IMDS tokens that echo ``resource``.
    """
    auth = defaults.get("_config", {}).get("auth", {})
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    query = {k: v[0] for k, v in parse_qs(parts.query).items()}

    if host == "169.254.169.254" or parts.path.startswith("/metadata/"):
        if "/identity/" in parts.path or "token" in parts.path:
            return _token(auth, resource=query.get("resource") or _resource_of(query.get("scope", "")),
                          client_id=query.get("client_id") or query.get("mi_res_id") or "mock-client-id")
        return auth.get("imds", {})

    if "openid-configuration" in parts.path:
        tenant = parts.path.strip("/").split("/", 1)[0] or "common"
        base = f"https://{host}/{tenant}"
        v2 = "/v2.0/" in parts.path or parts.path.endswith("/v2.0")
        prefix = f"{base}/oauth2/v2.0" if v2 else f"{base}/oauth2"
        return {
            "issuer": f"https://{host}/{tenant}/v2.0" if v2 else f"https://sts.windows.net/{tenant}/",
            "jwks_uri": f"{base}/discovery/v2.0/keys" if v2 else f"{base}/discovery/keys",
            "response_modes_supported": ["query", "fragment", "form_post"],
            "tenant_region_scope": "NA",
            "cloud_instance_name": "microsoftonline.com",
            **auth.get("openid_config", {}),
            "authorization_endpoint": f"{prefix}/authorize",
            "token_endpoint": f"{prefix}/token",
            "device_authorization_endpoint": f"{prefix}/devicecode",
            "end_session_endpoint": f"{prefix}/logout",
        }

    if "/discovery/instance" in parts.path:  # MSAL authority validation
        authorize = query.get("authorization_endpoint", f"https://{host}/common/oauth2/v2.0/authorize")
        tenant = urlsplit(authorize).path.strip("/").split("/", 1)[0] or "common"
        return {
            "tenant_discovery_endpoint": f"https://{host}/{tenant}/v2.0/.well-known/openid-configuration",
            "api-version": "1.1",
            "metadata": [{"preferred_network": "login.microsoftonline.com", "preferred_cache": "login.windows.net",
                          "aliases": _AUTHORITY_ALIASES}],
        }

    if "/keys" in parts.path:
        return auth.get("jwks", {})
    return _token(auth, resource=_resource_of(_form_scope(url)))


def _token(auth: dict, *, resource: str = "", client_id: str = "") -> dict:
    """A bearer token response (Entra ID or IMDS shape)."""
    token = dict(auth.get("token", {}))
    expires_in = int(token.get("expires_in", 3600))
    now = int(time.time())
    token.setdefault("access_token", "mock-access-token")
    token.setdefault("token_type", "Bearer")
    token["expires_in"] = expires_in
    token["expires_on"] = now + expires_in
    token["not_before"] = now
    if resource:
        token["resource"] = resource
    if client_id:
        token["client_id"] = client_id
    return token


def _resource_of(scope: str) -> str:
    """``https://vault.azure.net/.default`` -> ``https://vault.azure.net``."""
    first = (scope or "").split()[0] if scope else ""
    return first[: -len("/.default")] if first.endswith("/.default") else first


def _form_scope(url: str) -> str:
    return (parse_qs(urlsplit(url).query).get("scope") or [""])[0]


def _has_default(svc: str, method: str, defaults: dict) -> bool:
    svc_map = defaults.get(svc) if svc in defaults else (defaults.get("arm") if svc == "arm" else None)
    return isinstance(svc_map, dict) and (method.upper() in svc_map or "GET" in svc_map)


def _default_azure_body(svc: str, method: str, defaults: dict) -> dict:
    svc_map = defaults.get(svc, defaults.get("arm", {}))
    return svc_map.get(method.upper(), svc_map.get("GET", {"mocked": True, "service": svc}))


_SB_FACTORIES = ("get_queue_sender", "get_queue_receiver", "get_topic_sender", "get_subscription_receiver")


def _from_connection_string(make: Callable[[str, str, str], Any], consumer: bool) -> Callable[..., Any]:
    """``Client.from_connection_string(conn_str, [consumer_group,] eventhub_name=…)``."""

    def factory(cls: Any, conn_str: str, *args: Any, **kwargs: Any) -> Any:
        parts = _connection_parts(conn_str)
        group = kwargs.get("consumer_group") or (args[0] if consumer and args else "$Default")
        hub = kwargs.get("eventhub_name") or parts.get("entitypath", "")
        namespace = urlsplit(parts.get("endpoint", "")).hostname or ""
        return make(namespace, hub, group)
    return factory


def _constructor(make: Callable[[str, str, str], Any], path: str) -> Callable[..., Any]:
    """``Client(fully_qualified_namespace, [eventhub_name, [consumer_group,]] credential)``."""
    names = {"ServiceBusClient": ("fully_qualified_namespace", "credential"),
             "ServiceBusAdministrationClient": ("fully_qualified_namespace", "credential"),
             "EventHubProducerClient": ("fully_qualified_namespace", "eventhub_name", "credential"),
             "EventHubConsumerClient": ("fully_qualified_namespace", "eventhub_name", "consumer_group",
                                        "credential")}[path.split(":")[1]]

    def construct(cls: Any, *args: Any, **kwargs: Any) -> Any:
        values = {**dict(zip(names, args)), **kwargs}
        return make(values.get("fully_qualified_namespace") or "", values.get("eventhub_name") or "",
                    values.get("consumer_group") or "$Default")
    return construct


def _connection_parts(conn_str: str) -> Dict[str, str]:
    parts: Dict[str, str] = {}
    for item in str(conn_str or "").split(";"):
        key, sep, value = item.partition("=")
        if sep:
            parts[key.strip().lower()] = value.strip()
    return parts


def _import(path: str) -> Any:
    """``"pkg.module:Attr"`` -> attribute, or ``None`` if the SDK is not installed."""
    module, _, attr = path.partition(":")
    try:
        return getattr(importlib.import_module(module), attr)
    except (ImportError, AttributeError):
        return None


AzureEmulator = Callable[..., Optional[Reply]]

#: ``service -> emulator(storage, parsed_url, request, method, url, defaults)``; extend with
#: :func:`register_service`.
SERVICES: Dict[str, AzureEmulator] = {
    "blob": handle_blob,
    "cosmos": handle_cosmos,
    "keyvault": handle_keyvault,
    "storage_queue": handle_storage_queue,
    "table": handle_table,
    "appconfig": handle_appconfig,
    "servicebus": lambda sm, p, req, m, u, tpl, defaults: handle_servicebus(sm, p, req, m, u, defaults),
    "eventhubs": lambda sm, p, req, m, u, tpl, defaults: handle_eventhubs(sm, p, req, m, u, defaults),
}


def register_service(service: str, emulator: AzureEmulator) -> None:
    """Add (or replace) the emulator of an Azure HTTP service (the ``svc`` of the parsed URL)."""
    SERVICES[service] = emulator


def _is_azure_request(request: HttpRequest) -> bool:
    if cloud_provider_for_url(request.url) == "azure":
        return True
    return request.headers.get("User-Agent", "").startswith("azsdk-python")


class AzureInterceptor(BasePlugin):
    name = "azure"
    rule_fields = MATCH_FIELDS["azure"]

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)
        self.defaults = load_json(DEFAULTS_DIR / "azure.json", "map")

    @property
    def _defaults(self) -> dict:  # backwards compatibility
        return self.defaults

    # ------------------------------------------------------------------
    # Patching
    # ------------------------------------------------------------------

    def patch(self) -> None:
        transport.add_route("azure", _is_azure_request, self.handle)

        sm = self.storage
        # (namespace, event hub, consumer group) -> the adapter a client class creates
        makers: Dict[str, Callable[[str, str, str], Any]] = {
            "azure.servicebus:ServiceBusClient":
                lambda ns, hub, group: _MockServiceBusClient(sm, self, namespace=ns),
            "azure.servicebus.aio:ServiceBusClient":
                lambda ns, hub, group: AsyncAdapter(_MockServiceBusClient(sm, self, namespace=ns), _SB_FACTORIES),
            "azure.servicebus.management:ServiceBusAdministrationClient":
                lambda ns, hub, group: _MockServiceBusAdministrationClient(sm, self),
            "azure.servicebus.aio.management:ServiceBusAdministrationClient":
                lambda ns, hub, group: AsyncAdapter(_MockServiceBusAdministrationClient(sm, self), ADMIN_PAGED),
            "azure.eventhub:EventHubProducerClient":
                lambda ns, hub, group: _MockEventHubProducerClient(hub or "default", sm, self),
            "azure.eventhub.aio:EventHubProducerClient":
                lambda ns, hub, group: _MockAsyncEventHubProducerClient(hub or "default", sm, self),
            "azure.eventhub:EventHubConsumerClient":
                lambda ns, hub, group: _MockEventHubConsumerClient(hub or "default", group, sm, self, ns),
            "azure.eventhub.aio:EventHubConsumerClient":
                lambda ns, hub, group: _MockAsyncEventHubConsumerClient(hub or "default", group, sm, self, ns),
        }
        patched = []
        for path, make in makers.items():
            cls = _import(path)
            if cls is not None:
                consumer = path.endswith("ConsumerClient")
                self._patches.patch(cls, "from_connection_string", classmethod(_from_connection_string(make, consumer)))
                self._patches.patch(cls, "__new__", staticmethod(_constructor(make, path)))
                patched.append(path.replace("azure.", "").replace(":", "."))
        _log.info("Azure interceptor activated", extra={"mm_amqp_clients": patched})

    def unpatch(self) -> None:
        transport.remove_route("azure")

    # ------------------------------------------------------------------
    # Handling
    # ------------------------------------------------------------------

    def handle(self, request: HttpRequest) -> Any:
        url, method = request.url, request.method
        svc = _parse_azure_url(url)["svc"]
        call = http_call(
            "azure", request, service=svc,
            fields={"service": svc, "operation": method},
            aliases=(f"{svc}.{method}",),
            context={"service": svc},
        )
        return self.intercept(
            call.operation, self._handle_azure_request, request, url, method,
            call=call,
            original=lambda: PASSTHROUGH,
            generic=Reply(200, {"Content-Type": "application/json"}, {"mocked": True}),
            adapt=_adapt_custom,
            from_rule=lambda rule: reply_from_rule(rule, {"Content-Type": "application/json"}),
            rule_also=("http",),
        )

    def _handle_azure_request(self, request: Any, url: str, method: str) -> Reply:
        if _is_auth_url(url, self.defaults):
            annotate(source="auth")
            return Reply(200, {"Content-Type": "application/json"}, _mock_auth_response(url, method, self.defaults))

        parsed = _parse_azure_url(url)
        emulator = SERVICES.get(parsed["svc"])
        if emulator is not None and self.storage_ready:
            tpl = self.defaults.get(parsed["svc"], {})
            try:
                result = emulator(self.storage, parsed, request, method, url, tpl, self.defaults)
            except TypeError:  # emulators with the original 6-argument signature
                result = emulator(self.storage, parsed, request, method, url, tpl)
            if result is not None:
                annotate(source="state")
                return result

        # an Azure host MockMesh knows nothing about gets a made-up answer
        annotate(source="default" if _has_default(parsed["svc"], method, self.defaults) else "generic")
        return Reply(200, {"Content-Type": "application/json"}, _default_azure_body(parsed["svc"], method, self.defaults))


def _adapt_custom(result: Any) -> Reply:
    """Custom handlers may return a ``Reply``, ``(status, body[, headers])`` or a JSON body."""
    reply = Reply.coerce(result)
    reply.headers = {"Content-Type": "application/json", **reply.headers}
    return reply
