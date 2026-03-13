from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.azure.blob import handle_blob
from mockmesh.interceptors.azure.cosmos import handle_cosmos
from mockmesh.interceptors.azure.keyvault import handle_keyvault
from mockmesh.interceptors.azure.servicebus import handle_servicebus, _MockServiceBusClient
from mockmesh.interceptors.azure.utils import _enc, _get_body
from mockmesh.interceptors.loader import load_json, merge_override
from mockmesh.interceptors.responses import FakeAzureResponse
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.azure")

_SUB = "00000000-mock-0000-0000-000000000000"
_RG  = "mock-rg"
_LOC = "eastus"

_DEFAULTS_JSON       = Path(__file__).parent.parent.parent / "defaults" / "azure.json"
_DEFAULT_RESPONSES: dict = load_json(_DEFAULTS_JSON, "map")


def _reload_azure_responses(override_path: Optional[str] = None) -> dict:
    return merge_override(load_json(_DEFAULTS_JSON, "map"), override_path, "map")  # type: ignore[return-value]


def _default_azure_body(svc: str, method: str) -> dict:
    svc_map = _DEFAULT_RESPONSES.get(svc, _DEFAULT_RESPONSES.get("arm", {}))
    return svc_map.get(method.upper(), svc_map.get("GET", {"mocked": True, "service": svc}))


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
        out["svc"] = "sql"; return out

    if "redis.cache.windows.net" in url:
        out["svc"] = "redis"; return out

    if "servicebus.windows.net" in url:
        out["svc"] = "servicebus"
        m = re.match(r"https://[^/]+\.servicebus\.windows\.net/([^/?]+)", url)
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
        if "/managedClusters" in url:   out["svc"] = "aks"
        elif "/containerGroups" in url: out["svc"] = "aci"
        elif "/containerApps" in url:   out["svc"] = "containerapp"
        return out

    return out


def _is_auth_url(url: str) -> bool:
    return any(h in url for h in _DEFAULT_RESPONSES.get("auth", {}).get("hosts", []))


def _mock_auth_response(url: str, method: str) -> dict:
    auth = _DEFAULT_RESPONSES.get("auth", {})
    if "openid-configuration" in url or ".well-known" in url:
        return auth.get("openid_config", {})
    if "discovery" in url and "keys" in url:
        return auth.get("jwks", {})
    if "169.254.169.254" in url and "instance" in url:
        return auth.get("imds", {})
    return auth.get("token", {})


class _MockBlobProperties:
    def __init__(self, size: int, etag: str, content_type: str = "application/octet-stream") -> None:
        self.size              = size
        self.etag              = etag
        self.content_type      = content_type
        self.content_encoding  = None
        self.content_language  = None
        self.content_md5       = None
        self.cache_control     = None
        self.content_disposition = None
        self.content_settings  = self


class _MockStorageStreamDownloader:
    def __init__(self, data: bytes, content_type: str = "application/octet-stream",
                 etag: str = '"mock-etag"') -> None:
        self._data      = data
        self._pos       = 0
        self.size       = len(data)
        self.properties = _MockBlobProperties(len(data), etag, content_type)

    def readall(self) -> bytes:
        return self._data

    def read(self, length: int = -1) -> bytes:
        if length < 0:
            result, self._pos = self._data[self._pos:], len(self._data)
        else:
            result = self._data[self._pos: self._pos + length]
            self._pos += len(result)
        return result

    def chunks(self):
        yield self._data

    def __iter__(self):
        yield self._data


class AzureInterceptor(BasePlugin):
    name = "azure"

    def __init__(self, response_engine: "ResponseEngine") -> None:
        super().__init__(response_engine)
        self._original_send: Any             = None
        self._original_download_blob: Any    = None
        self._original_sb_from_conn_str: Any = None
        self._transport_cls: Any             = None
        self._blob_client_cls: Any           = None
        self._sb_client_cls: Any             = None

    def activate(self, config: dict, storage: Optional["StorageManager"] = None,
                 azure_responses: Optional[str] = None, **_: Any) -> None:
        self.storage = storage
        global _DEFAULT_RESPONSES
        _DEFAULT_RESPONSES = _reload_azure_responses(azure_responses)
        try:
            import azure.core.pipeline.transport._requests_basic as _t  # type: ignore
            self._transport_cls = _t.RequestsTransport
        except ImportError:
            _log.info("azure-core not installed – Azure interceptor skipped")
            return
        try:
            from azure.storage.blob import BlobClient as _BC  # type: ignore
            self._blob_client_cls = _BC
        except ImportError:
            self._blob_client_cls = None
        try:
            from azure.servicebus import ServiceBusClient as _SBC  # type: ignore
            self._sb_client_cls = _SBC
        except ImportError:
            self._sb_client_cls = None
        self._patch()
        self._active = True
        _log.info("Azure interceptor activated",
                  extra={"mm_patched": "RequestsTransport.send + BlobClient.download_blob"
                                       " + ServiceBusClient.from_connection_string"})

    def deactivate(self) -> None:
        if not self._active:
            return
        self._unpatch()
        self._active = False
        _log.info("Azure interceptor deactivated")

    def _patch(self) -> None:
        interceptor = self
        self._original_send = self._transport_cls.send

        def _mock_send(transport_self: Any, request: Any, **kwargs: Any) -> Any:
            url:    str = getattr(request, "url",    "") or ""
            method: str = (getattr(request, "method", "GET") or "GET").upper()
            if _is_auth_url(url):
                _log.info("Azure intercepted (auth mock)", extra={"mm_url": url[:80]})
                return FakeAzureResponse(200, {"Content-Type": "application/json"},
                                         _enc(_mock_auth_response(url, method)))
            if interceptor.storage and interceptor.storage._ready:
                result = interceptor._dispatch_storage(request, url, method)
                if result is not None:
                    _log.info("Azure intercepted (storage)", extra={"mm_url": url[:80]})
                    return result
            parsed = _parse_azure_url(url)
            _log.info("Azure intercepted (config mock)",
                      extra={"mm_svc": parsed["svc"], "mm_method": method, "mm_url": url[:80]})
            return FakeAzureResponse(200, {"Content-Type": "application/json"},
                                     _enc(_default_azure_body(parsed["svc"], method)))

        self._transport_cls.send = _mock_send  # type: ignore

        if self._blob_client_cls is not None:
            self._original_download_blob = self._blob_client_cls.download_blob

            def _mock_download_blob(blob_self: Any, offset: Any = None,
                                    length: Any = None, **kwargs: Any) -> Any:
                url    = getattr(blob_self, "url", "") or ""
                parsed = _parse_azure_url(url)
                if (interceptor.storage and interceptor.storage._ready
                        and parsed["svc"] == "blob" and parsed["path"]):
                    obj = interceptor.storage.az_blob_get(parsed["container"], parsed["path"])
                    if obj:
                        return _MockStorageStreamDownloader(
                            data=obj["Body"],
                            content_type=obj.get("ContentType", "application/octet-stream"),
                            etag=obj.get("ETag", '"mock-etag"'),
                        )
                return _MockStorageStreamDownloader(b"")

            self._blob_client_cls.download_blob = _mock_download_blob  # type: ignore

        if self._sb_client_cls is not None:
            self._original_sb_from_conn_str = self._sb_client_cls.from_connection_string
            _sm = self.storage

            @classmethod  # type: ignore[misc]
            def _mock_from_conn_str(cls, conn_str: str, **kwargs: Any):
                return _MockServiceBusClient(_sm)

            self._sb_client_cls.from_connection_string = _mock_from_conn_str  # type: ignore

    def _unpatch(self) -> None:
        if self._transport_cls and self._original_send:
            self._transport_cls.send = self._original_send
            self._original_send = None
        if self._blob_client_cls and self._original_download_blob:
            self._blob_client_cls.download_blob = self._original_download_blob
            self._original_download_blob = None
        if self._sb_client_cls and self._original_sb_from_conn_str:
            self._sb_client_cls.from_connection_string = self._original_sb_from_conn_str
            self._original_sb_from_conn_str = None

    def _dispatch_storage(self, request: Any, url: str, method: str) -> Optional[FakeAzureResponse]:
        sm     = self.storage
        parsed = _parse_azure_url(url)
        tpl    = _DEFAULT_RESPONSES.get(parsed["svc"], {})
        handlers = {
            "blob":       handle_blob,
            "cosmos":     handle_cosmos,
            "servicebus": lambda sm, p, req, m, u, t: handle_servicebus(sm, p, req, m, u, _DEFAULT_RESPONSES),
            "keyvault":   handle_keyvault,
        }
        handler = handlers.get(parsed["svc"])
        return handler(sm, parsed, request, method, url, tpl) if handler else None
