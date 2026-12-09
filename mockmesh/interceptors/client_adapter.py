"""Helper for *client adapters* – fake client classes for non-HTTP protocols.

Redis, MongoDB, SQL, Kafka, RabbitMQ, Service Bus and Event Hubs don't speak
HTTP, so MockMesh replaces their client classes. Each public method of such a
fake is one :class:`~mockmesh.core.call.Call` through the shared pipeline, so
custom handlers, rules, the fallback policy and recording work exactly as for
HTTP providers. Calls made *inside* another command (e.g. ``setex`` → ``set``)
are not recorded twice.
"""
from __future__ import annotations

import contextvars
from typing import Any, Callable, Dict, Optional, Tuple

from mockmesh.core.call import Call

_inside: "contextvars.ContextVar[bool]" = contextvars.ContextVar("mockmesh_client_command", default=False)


def command(
    plugin: Any,
    provider: str,
    operation: str,
    run: Callable[[], Any],
    *,
    target: str = "",
    fields: Optional[Dict[str, Any]] = None,
    params: Any = None,
    aliases: Tuple[str, ...] = (),
    context: Optional[Dict[str, Any]] = None,
    adapt: Optional[Callable[[Any], Any]] = None,
    from_rule: Optional[Callable[[Any], Any]] = None,
    kind: str = "client",
) -> Any:
    """Run one client-library command through ``plugin``'s pipeline (``run`` is the built-in)."""
    if plugin is None or _inside.get():
        return run()

    def emulate() -> Any:
        token = _inside.set(True)
        try:
            return run()
        finally:
            _inside.reset(token)

    call = Call(provider=provider, operation=operation, service=provider, target=target, kind=kind,
                fields={"operation": operation, **(fields or {})}, params=params,
                aliases=tuple(a for a in aliases if a), context=dict(context or {}))
    return plugin.intercept(operation, emulate, call=call, adapt=adapt, from_rule=from_rule)
