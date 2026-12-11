"""MockMesh – run code that talks to AWS, Azure, GCP, Kafka, RabbitMQ, SQL,
MongoDB, Redis and HTTP APIs entirely locally.

Typical use::

    import mockmesh

    mockmesh.initialize()          # patch every installed SDK
    ...                            # run your code / tests
    mockmesh.shutdown()            # restore the real SDKs

or, scoped::

    with mockmesh.engine(persist=False) as mm:
        ...
"""
from __future__ import annotations

import logging
import warnings
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Union

from mockmesh.config.resolver import ConfigResolver, Resolution, ResolutionTier
from mockmesh.core.call import Call, Reply
from mockmesh.core.engine import MockMeshEngine
from mockmesh.core.errors import (
    AwsServiceError,
    ConfigError,
    InterceptError,
    MockMeshError,
    ServiceError,
    UnknownOperationError,
)
from mockmesh.core.fallback import FallbackConfig
from mockmesh.core.providers import detect_available_providers
from mockmesh.core.recorder import CallJournal, CallRecord
from mockmesh.core.registry import PluginRegistry
from mockmesh.plugins.base import BasePlugin
from mockmesh.response.engine import MockResponse, ResponseEngine
from mockmesh.storage.manager import StorageManager

__version__ = "1.0.0"  # keep in sync with pyproject.toml

__all__ = [
    "initialize", "shutdown", "engine", "reset", "get_engine",
    "register_plugin", "register_handler", "unregister_handler", "register_fallback",
    "inject_fault", "clear_faults",
    "detect_available_providers",
    "MockMeshEngine", "BasePlugin", "MockResponse", "ResponseEngine",
    "StorageManager", "ConfigResolver", "Resolution", "ResolutionTier",
    "MockMeshError", "InterceptError", "UnknownOperationError", "ServiceError", "AwsServiceError",
    "ConfigError", "FallbackConfig", "Call", "Reply", "CallJournal", "CallRecord", "calls", "validate_config",
]

_active_engine: Optional[MockMeshEngine] = None
_active_args: dict = {}


def engine(
    config_path: Optional[str | Path] = None,
    storage_path: Optional[str | Path] = None,
    log_level: int = logging.INFO,
    console_log: bool = False,
    json_console: bool = True,
    plugins: Optional[list] = None,
    responses_path: Optional[str | Path] = None,
    use_json_log: Optional[bool] = None,
    fallback_mode: str = "mock",
    on_intercept_error: Optional[Callable[..., Any]] = None,
    *,
    providers: Optional[Iterable[str]] = None,
    persist: bool = True,
    telemetry: Any = None,
    capture_payloads: bool = False,
    journal_size: int = 1000,
    strict: Union[bool, Iterable[str]] = False,
    record: Optional[str | Path] = None,
) -> MockMeshEngine:
    """Create an engine without starting it (use as a context manager or call ``start()``).

    Args:
        config_path: JSON rules file (``{"http": {"rules": [...]}, "aws": ...}``).
        storage_path: Workspace directory. Defaults to ``./.mockmesh``.
        responses_path: Folder of per-provider overrides (``aws.json``, ``kafka.json`` …).
        fallback_mode: ``"mock"`` (default), ``"passthrough"`` or ``"error"`` when an interceptor fails.
        on_intercept_error: ``callback(provider, operation, exc)``; a non-``None`` return value is used.
        providers: Only mock these providers (default: every provider whose SDK is installed).
        persist: ``False`` keeps all state in a temporary directory deleted on stop.
        use_json_log: Shortcut for ``console_log=True, json_console=use_json_log``.
        telemetry: OpenTelemetry spans – ``None`` (auto: on when ``opentelemetry-api`` is
            installed), ``False``, ``True`` or a ``TracerProvider``.
        capture_payloads: Attach request parameters to spans.
        journal_size: Number of calls kept in ``engine.calls``.
        strict: Never make an answer up – ``True`` or a list of providers. Unknown
            operations raise :class:`UnknownOperationError`, failing emulators or
            handlers raise :class:`InterceptError`, and reads of missing objects,
            secrets … get the service's real "not found" error.
        record: A rules file. Requests it has rules for are replayed; every other
            HTTP / Azure / GCP REST / AWS call goes to the real service and its
            response is appended to the file (credentials and secret values never are).
    """
    if use_json_log is not None:
        console_log, json_console = True, use_json_log
    return MockMeshEngine(
        config_path=config_path,
        storage_path=storage_path,
        log_level=log_level,
        console_log=console_log,
        json_console=json_console,
        plugins=plugins,
        responses_path=responses_path,
        fallback_mode=fallback_mode,
        on_intercept_error=on_intercept_error,
        providers=providers,
        persist=persist,
        telemetry=telemetry,
        capture_payloads=capture_payloads,
        journal_size=journal_size,
        strict=strict,
        record=record,
    )


def initialize(
    config_path: Optional[str | Path] = None,
    storage_path: Optional[str | Path] = None,
    log_level: int = logging.INFO,
    console_log: bool = False,
    json_console: bool = True,
    plugins: Optional[list] = None,
    responses_path: Optional[str | Path] = None,
    use_json_log: Optional[bool] = None,
    fallback_mode: str = "mock",
    on_intercept_error: Optional[Callable[..., Any]] = None,
    *,
    providers: Optional[Iterable[str]] = None,
    persist: bool = True,
    telemetry: Any = None,
    capture_payloads: bool = False,
    journal_size: int = 1000,
    strict: Union[bool, Iterable[str]] = False,
    record: Optional[str | Path] = None,
) -> MockMeshEngine:
    """Start the global MockMesh engine (idempotent). See :func:`engine` for arguments."""
    global _active_engine, _active_args  # noqa: PLW0603
    args = {k: v for k, v in locals().items() if k in _INIT_DEFAULTS}
    if _active_engine is not None:
        changed = {k for k, v in args.items() if v != _active_args.get(k, _INIT_DEFAULTS[k])}
        if changed:
            warnings.warn(
                f"mockmesh.initialize() called while MockMesh is already running; "
                f"ignoring {sorted(changed)}. Call mockmesh.shutdown() first to re-configure.",
                RuntimeWarning, stacklevel=2,
            )
        return _active_engine
    _active_engine = engine(
        config_path=config_path, storage_path=storage_path, log_level=log_level,
        console_log=console_log, json_console=json_console, plugins=plugins,
        responses_path=responses_path, use_json_log=use_json_log, fallback_mode=fallback_mode,
        on_intercept_error=on_intercept_error, providers=providers, persist=persist,
        telemetry=telemetry, capture_payloads=capture_payloads, journal_size=journal_size, strict=strict,
        record=record,
    )
    try:
        _active_engine.start()
    except BaseException:
        _active_engine = None
        raise
    _active_args = args
    return _active_engine


_INIT_DEFAULTS = {
    "config_path": None, "storage_path": None, "log_level": logging.INFO, "console_log": False,
    "json_console": True, "plugins": None, "responses_path": None, "use_json_log": None,
    "fallback_mode": "mock", "on_intercept_error": None, "providers": None, "persist": True,
    "telemetry": None, "capture_payloads": False, "journal_size": 1000, "strict": False,
    "record": None,
}


def shutdown() -> None:
    """Stop the global engine and restore every patched SDK."""
    global _active_engine, _active_args  # noqa: PLW0603
    if _active_engine is not None:
        try:
            _active_engine.stop()
        finally:
            _active_engine, _active_args = None, {}


def get_engine() -> Optional[MockMeshEngine]:
    """The engine started by :func:`initialize`, or ``None``."""
    return _active_engine


def reset() -> None:
    """Clear all mocked state (S3 objects, DynamoDB items, queues …) of the global engine."""
    _require_engine().reset()


def register_plugin(plugin: BasePlugin) -> None:
    """Add a plugin to the running engine, or stage it for the next :func:`initialize`."""
    if _active_engine is not None:
        _active_engine.add_plugin(plugin)
        return
    staged = PluginRegistry._instance
    if staged is None or staged.owner is not None:
        staged = PluginRegistry._instance = PluginRegistry()
    staged.register(plugin)


def register_handler(provider: str, operation: str, handler_fn: Optional[Callable[..., Any]] = None) -> Any:
    """Override one operation of the global engine. Usable as a decorator."""
    return _require_engine().register_handler(provider, operation, handler_fn)


def unregister_handler(provider: str, operation: str) -> None:
    """Remove a handler added with :func:`register_handler`."""
    _require_engine().unregister_handler(provider, operation)


def inject_fault(provider: str, operation: str = "*", **options: Any) -> Any:
    """Make matching calls of the global engine slow or fail; see :meth:`MockMeshEngine.inject_fault`."""
    return _require_engine().inject_fault(provider, operation, **options)


def clear_faults() -> None:
    """Remove every injected fault of the global engine."""
    _require_engine().clear_faults()


def register_fallback(provider: str, fallback_fn: Callable[..., Any]) -> None:
    """``fallback_fn(provider, operation, exc)`` answers when ``provider``'s interceptor fails."""
    _require_engine().register_fallback(provider, fallback_fn)


def calls() -> CallJournal:
    """Calls intercepted by the global engine (see :attr:`MockMeshEngine.calls`)."""
    return _require_engine().calls


def validate_config(path: str | Path) -> None:
    """Raise :class:`ConfigError` listing every problem in a rules file."""
    from mockmesh.config.loader import ConfigLoader

    if not Path(path).is_file():
        raise ConfigError(f"{path}: file not found")
    ConfigLoader(user_config_path=path).load()


def _require_engine() -> MockMeshEngine:
    if _active_engine is None:
        raise MockMeshError("MockMesh not initialized — call mockmesh.initialize() first")
    return _active_engine
