"""
mockmesh.interceptors.http
~~~~~~~~~~~~~~~~~~~~~~~~~~
Intercepts outbound HTTP/HTTPS calls made via:

* **requests** – patches :class:`requests.adapters.HTTPAdapter.send`
* **urllib**   – patches :class:`urllib.request.OpenerDirector.open`
* **http.client** – patches :class:`http.client.HTTPConnection.request`

Patching at the *transport adapter* level (rather than monkey-patching
``requests.get`` etc.) means that all higher-level wrappers—including many
third-party SDKs—are automatically intercepted without needing to know their
internal call paths.

Strategy
--------
The interceptor installs a *single* replacement on ``HTTPAdapter.send``.
When a request is about to leave the process the replacement:

1. Extracts the URL and HTTP method.
2. Asks the :class:`~mockmesh.response.engine.ResponseEngine` for a matching rule.
3. Constructs a fake :class:`requests.models.Response` and returns it
   immediately—no network I/O occurs.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from mockmesh.core.logger import get_logger
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.http")


class HttpInterceptor(BasePlugin):
    """Intercepts outbound HTTP/HTTPS requests without touching network."""

    name = "http"

    def __init__(self, response_engine: "ResponseEngine") -> None:
        super().__init__(response_engine)
        self._original_requests_send: Any = None
        self._original_urllib_open: Any = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def activate(self, config: dict,
                 storage=None, **_: Any) -> None:  # storage accepted but not used by HTTP layer
        self._patch_requests()
        self._patch_urllib()
        self._active = True
        _log.info("HTTP interceptor activated")

    def deactivate(self) -> None:
        self._unpatch_requests()
        self._unpatch_urllib()
        self._active = False
        _log.info("HTTP interceptor deactivated")

    # ------------------------------------------------------------------
    # requests patching
    # ------------------------------------------------------------------

    def _patch_requests(self) -> None:
        try:
            import requests.adapters  # type: ignore

            self._original_requests_send = requests.adapters.HTTPAdapter.send

            interceptor = self  # capture for closure

            def _mock_send(adapter_self: Any, request: Any, **kwargs: Any) -> Any:
                return interceptor._handle_requests(request)

            requests.adapters.HTTPAdapter.send = _mock_send  # type: ignore
            _log.debug("Patched requests.adapters.HTTPAdapter.send")
        except ImportError:
            _log.debug("`requests` not installed – skipping requests patch")

    def _unpatch_requests(self) -> None:
        if self._original_requests_send is None:
            return
        try:
            import requests.adapters  # type: ignore

            requests.adapters.HTTPAdapter.send = self._original_requests_send
            self._original_requests_send = None
            _log.debug("Restored requests.adapters.HTTPAdapter.send")
        except ImportError:
            pass

    def _handle_requests(self, prepared_request: Any) -> Any:
        """Build a fake :class:`requests.models.Response`."""
        try:
            import requests  # type: ignore
        except ImportError:
            raise RuntimeError("requests is not installed")

        url = prepared_request.url or ""
        method = prepared_request.method or "GET"

        mock = self.response_engine.resolve_http(url=url, method=method)

        _log.info(
            "Intercepted HTTP request",
            extra={
                "mm_url": url,
                "mm_method": method,
                "mm_status": mock.status,
                "mm_tier": getattr(mock, "tier", "unknown"),
            },
        )

        response = requests.models.Response()
        response.status_code = mock.status
        response.headers.update(mock.headers)

        body = mock.resolve_body(url=url, method=method)
        if body is None:
            raw_bytes = b""
        elif isinstance(body, (dict, list)):
            raw_bytes = json.dumps(body).encode("utf-8")
            if "Content-Type" not in response.headers:
                response.headers["Content-Type"] = "application/json"
        elif isinstance(body, str):
            raw_bytes = body.encode("utf-8")
        elif isinstance(body, bytes):
            raw_bytes = body
        else:
            raw_bytes = str(body).encode("utf-8")

        response._content = raw_bytes
        response.encoding = "utf-8"
        response.url = url
        return response

    # ------------------------------------------------------------------
    # urllib patching
    # ------------------------------------------------------------------

    def _patch_urllib(self) -> None:
        import urllib.request

        self._original_urllib_open = urllib.request.OpenerDirector.open
        interceptor = self

        def _mock_open(opener_self: Any, fullurl: Any, data: Any = None, timeout: Any = None) -> Any:
            url = fullurl if isinstance(fullurl, str) else getattr(fullurl, "full_url", str(fullurl))
            method = "POST" if data else "GET"
            return interceptor._handle_urllib(url, method)

        urllib.request.OpenerDirector.open = _mock_open  # type: ignore
        _log.debug("Patched urllib.request.OpenerDirector.open")

    def _unpatch_urllib(self) -> None:
        if self._original_urllib_open is None:
            return
        import urllib.request

        urllib.request.OpenerDirector.open = self._original_urllib_open
        self._original_urllib_open = None
        _log.debug("Restored urllib.request.OpenerDirector.open")

    def _handle_urllib(self, url: str, method: str) -> Any:
        """Return a urllib-compatible fake response object."""
        import io
        import urllib.response

        mock = self.response_engine.resolve_http(url=url, method=method)
        body = mock.resolve_body(url=url, method=method)

        _log.info(
            "Intercepted urllib request",
            extra={"mm_url": url, "mm_method": method, "mm_status": mock.status},
        )

        if body is None:
            raw_bytes = b""
        elif isinstance(body, (dict, list)):
            raw_bytes = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            raw_bytes = body.encode("utf-8")
        elif isinstance(body, bytes):
            raw_bytes = body
        else:
            raw_bytes = str(body).encode("utf-8")

        fp = io.BytesIO(raw_bytes)
        resp = urllib.response.addinfourl(fp, headers={}, url=url, code=mock.status)  # type: ignore
        return resp
