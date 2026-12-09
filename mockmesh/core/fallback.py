"""Fallback policy and custom-handler lookup used by :mod:`mockmesh.core.pipeline`.

* :class:`FallbackConfig` – what happens when an emulator fails: return a
  generic mock (``"mock"``), call the real service (``"passthrough"``) or
  raise :class:`InterceptError` (``"error"``), optionally per provider; and
  whether *strict mode* is on (no made-up answers, real "not found" errors).
* :func:`find_custom_handler` / :func:`call_flexibly` – how handlers registered
  with ``register_handler`` are found and called.
"""
from __future__ import annotations

import fnmatch
import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, FrozenSet, Iterable, Literal, Optional, Tuple, Union

from mockmesh.core.logger import get_logger

_log = get_logger("fallback")

FALLBACK_MODES = ("mock", "passthrough", "error")
FallbackMode = Literal["mock", "passthrough", "error"]


@dataclass
class FallbackConfig:
    """What happens when an interceptor fails to handle a call."""

    mode: FallbackMode = "mock"
    provider_overrides: Dict[str, str] = field(default_factory=dict)
    on_intercept_error: Optional[Callable[..., Any]] = field(default=None, repr=False)
    #: ``True`` (every provider), a collection of provider names, or ``False``.
    strict: Union[bool, Iterable[str]] = False

    def __post_init__(self) -> None:
        _validate_mode(self.mode)
        for mode in self.provider_overrides.values():
            _validate_mode(mode)
        if not isinstance(self.strict, bool):
            if isinstance(self.strict, str):
                self.strict = (self.strict,)
            self.strict = frozenset(str(p) for p in self.strict)

    def effective_mode(self, provider: str) -> str:
        return self.provider_overrides.get(provider, self.mode)

    def is_strict(self, provider: str) -> bool:
        """Strict mode for ``provider``: unknown operations raise :class:`UnknownOperationError`,
        a failing emulator or handler raises :class:`InterceptError`, and stateful emulators
        answer reads of missing data with the service's real "not found" error."""
        strict: Union[bool, FrozenSet[str]] = self.strict  # type: ignore[assignment]
        return strict if isinstance(strict, bool) else provider in strict


def _validate_mode(mode: str) -> None:
    if mode not in FALLBACK_MODES:
        raise ValueError(f"Invalid fallback mode {mode!r}; expected one of {FALLBACK_MODES}")


# ---------------------------------------------------------------------------
# Custom handlers
# ---------------------------------------------------------------------------

HandlerMap = Dict[Tuple[str, str], Callable[..., Any]]


def find_custom_handler(
    custom_handlers: Optional[HandlerMap],
    provider: str,
    operations: Iterable[str],
) -> Optional[Callable[..., Any]]:
    """Exact ``(provider, operation)`` match first, then glob patterns."""
    if not custom_handlers:
        return None
    ops = [op for op in operations if op]
    for op in ops:
        fn = custom_handlers.get((provider, op))
        if fn is not None:
            return fn
    for (prov, pattern), fn in custom_handlers.items():
        if prov != provider or not any(ch in pattern for ch in "*?["):
            continue
        if any(fnmatch.fnmatchcase(op, pattern) for op in ops):
            return fn
    return None


def call_flexibly(
    fn: Callable[..., Any],
    args: tuple,
    kwargs: dict,
    context: Optional[dict],
) -> Any:
    """Call a user handler with whatever signature it declares.

    * ``fn(*args, **kwargs)`` – the interceptor's native arguments (original API)
    * ``fn(**context)`` / ``fn(service=..., params=...)`` – named context values
    * ``fn()`` – no arguments
    """
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn(*args, **kwargs)

    ctx = context or {}
    params = list(sig.parameters.values())
    named = [p for p in params if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)]
    has_var_kw = any(p.kind is p.VAR_KEYWORD for p in params)
    has_var_pos = any(p.kind is p.VAR_POSITIONAL for p in params)

    if ctx:
        # Named parameters that all come from the context: fn(service, params)
        required = [p for p in named if p.default is p.empty]
        if named and all(p.name in ctx for p in required) and any(p.name in ctx for p in named):
            chosen = ctx if has_var_kw else {p.name: ctx[p.name] for p in named if p.name in ctx}
            return fn(**chosen)
        # Only **kwargs: lambda **kw: ...
        if has_var_kw and not named and not has_var_pos:
            return fn(**ctx)

    try:
        sig.bind(*args, **kwargs)
    except TypeError:
        if not any(p.default is p.empty for p in named) and not has_var_pos:
            return fn()
    return fn(*args, **kwargs)


# ---------------------------------------------------------------------------
# safe_intercept (kept for compatibility – the logic lives in Pipeline)
# ---------------------------------------------------------------------------

def safe_intercept(
    *,
    provider: str,
    operation: str,
    handler_fn: Callable[..., Any],
    handler_args: tuple = (),
    handler_kwargs: Optional[dict] = None,
    fallback_config: Optional[FallbackConfig],
    original_fn: Optional[Callable[..., Any]] = None,
    original_args: tuple = (),
    original_kwargs: Optional[dict] = None,
    generic_response: Any = None,
    custom_handlers: Optional[dict] = None,
    aliases: Tuple[str, ...] = (),
    adapt_custom: Optional[Callable[[Any], Any]] = None,
    context: Optional[dict] = None,
) -> Any:
    """Run one call through :class:`~mockmesh.core.pipeline.Pipeline` (without recording)."""
    from mockmesh.core.call import Call
    from mockmesh.core.pipeline import Pipeline

    kwargs = handler_kwargs or {}
    pipeline = Pipeline(handlers=custom_handlers or {}, fallback=fallback_config)
    call = Call(provider=provider, operation=operation, aliases=tuple(aliases), context=dict(context or {}))
    return pipeline.run(
        call, (lambda *a: handler_fn(*a, **kwargs)), *handler_args,
        original=original_fn, original_args=original_args, original_kwargs=original_kwargs,
        generic=generic_response, adapt=adapt_custom,
    )
