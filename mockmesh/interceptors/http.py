"""The ``http`` provider: answers any HTTP request no cloud provider claims.

All HTTP client libraries are hooked once, in :mod:`mockmesh.interceptors.transport`
(requests, urllib3, httpx, urllib/http.client). Cloud providers register a
route there (Azure and GCP by host name); this plugin is the fallback route
that answers from ``http`` rules, and the shared helpers here turn an
:class:`~mockmesh.interceptors.transport.HttpRequest` into a
:class:`~mockmesh.core.call.Call` for every HTTP-based provider.
"""
from __future__ import annotations

import copy
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Tuple

from mockmesh.config.resolver import http_fields
from mockmesh.config.validation import HTTP_FIELDS
from mockmesh.core.call import Call, Reply, annotate, encode_body
from mockmesh.core.logger import get_logger
from mockmesh.interceptors.transport import PASSTHROUGH, HttpRequest, transport
from mockmesh.plugins.base import BasePlugin

if TYPE_CHECKING:
    from mockmesh.config.resolver import Resolution
    from mockmesh.response.engine import ResponseEngine

_log = get_logger("interceptors.http")

__all__ = ["HttpInterceptor", "http_call", "reply_from_rule", "encode_body", "router"]

Matcher = Callable[[str], bool]
Handler = Callable[..., Any]

#: Backwards-compatible name of the shared HTTP router.
router = transport


# ---------------------------------------------------------------------------
# Shared by every HTTP-based provider (http, azure, gcp)
# ---------------------------------------------------------------------------

def operation_aliases(method: str, url: str) -> Tuple[str, ...]:
    base = url.split("?", 1)[0]
    return (url, base, f"{method} {base}", f"{method} {url[:80]}")


def request_context(method: str, url: str, request: Any = None, body: Optional[bytes] = None) -> Dict[str, Any]:
    raw = body if body is not None else (getattr(request, "body", b"") or b"")
    try:
        import json

        parsed = json.loads(raw) if raw else None
    except (ValueError, UnicodeDecodeError):
        parsed = None
    return {
        "method": method, "url": url, "request": request,
        "headers": dict(getattr(request, "headers", {}) or {}),
        "body": raw, "json": parsed,
    }


def http_call(provider: str, request: HttpRequest, *, operation: Optional[str] = None, service: str = "",
              fields: Optional[Dict[str, Any]] = None, aliases: Tuple[str, ...] = (),
              context: Optional[Dict[str, Any]] = None) -> Call:
    """The :class:`Call` for an HTTP request (``match`` fields: url, method, host, path …)."""
    method, url = request.method, request.url
    ctx = request_context(method, url, request, request.body)
    return Call(
        provider=provider,
        operation=operation or f"{method} {url}",
        service=service,
        target=url.split("?", 1)[0],
        fields={**http_fields(url, method), **(fields or {})},
        params=ctx["json"] if ctx["json"] is not None else (request.body or None),
        aliases=tuple(aliases) + operation_aliases(method, url),
        context={**ctx, **(context or {})},
    )


def reply_from_rule(rule: "Resolution", default_headers: Optional[Dict[str, str]] = None) -> Reply:
    return Reply(rule.status, {**(default_headers or {}), **rule.headers}, copy.deepcopy(rule.body))


# ---------------------------------------------------------------------------
# Plugin
# ---------------------------------------------------------------------------

class HttpInterceptor(BasePlugin):
    """Answers HTTP requests (any client library) from the ``http`` rules."""

    name = "http"
    rule_fields = HTTP_FIELDS

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        super().__init__(response_engine)

    # Backwards-compatible registration API (handler(adapter, request, **kw) -> requests.Response).
    @classmethod
    def register_url_dispatcher(cls, provider: str, url_matcher: Matcher, handler: Handler) -> None:
        transport.add_route(provider, lambda req: url_matcher(req.url), lambda req: handler(None, req))

    @classmethod
    def unregister_url_dispatcher(cls, provider: str) -> None:
        transport.remove_route(provider)

    # -- lifecycle -------------------------------------------------------

    def patch(self) -> None:
        transport.set_fallback(self.handle)
        _log.info("HTTP interceptor activated", extra={"mm_hooks": transport.installed})

    def unpatch(self) -> None:
        if transport.fallback == self.handle:
            transport.set_fallback(None)

    # -- handling ----------------------------------------------------------

    def handle(self, request: HttpRequest) -> Any:
        call = http_call("http", request)
        return self.intercept(
            call.operation, self._emulate, request,
            call=call,
            original=lambda: PASSTHROUGH,
            generic=Reply(200, {}, {"mocked": True}),
            adapt=Reply.coerce,
            from_rule=reply_from_rule,
            rule_also=("azure", "gcp"),
        )

    def _emulate(self, request: HttpRequest) -> Reply:
        rule = self.rules.match("http", http_fields(request.url, request.method), also=("azure", "gcp"))
        if rule is None or self.strict:  # strict: the built-in example rules are placeholders, too
            annotate(source="generic")
            return Reply(200, {}, {"mocked": True, "source": "generic-fallback"})
        annotate(source="default-rule")
        return reply_from_rule(rule)
