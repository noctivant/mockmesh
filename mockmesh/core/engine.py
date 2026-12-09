from __future__ import annotations

import logging
import tempfile
import warnings
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from mockmesh.config.loader import ConfigLoader
from mockmesh.core.fallback import FallbackConfig
from mockmesh.core.faults import Fault, FaultRegistry
from mockmesh.core.logger import close_file_logging, configure_logging, get_logger
from mockmesh.core.pipeline import Pipeline
from mockmesh.core.providers import (
    PROVIDER_SENTINELS as _PROVIDER_SENTINELS,  # noqa: F401 – backwards-compatible import
)
from mockmesh.core.providers import (
    PROVIDERS,
    PROVIDERS_BY_NAME,
    detect_available_providers,
)
from mockmesh.core.recorder import CallJournal, Recorder
from mockmesh.core.recording import Recording
from mockmesh.core.registry import PluginRegistry
from mockmesh.plugins.base import BasePlugin
from mockmesh.response.engine import ResponseEngine
from mockmesh.storage.manager import StorageManager

__all__ = ["MockMeshEngine", "detect_available_providers"]

_PLUGIN_ORDER: List[str] = [p.name for p in PROVIDERS]  # backwards compatibility
_BUILTIN_NAMES = frozenset(_PLUGIN_ORDER)


class MockMeshEngine:
    """Owns the configuration, storage and interceptors of one mocking session.

    Use it as a context manager, or call :meth:`start` / :meth:`stop`::

        with MockMeshEngine(persist=False) as mm:
            boto3.client("s3").put_object(Bucket="b", Key="k", Body=b"x")
            assert mm.storage.s3_get("b", "k")["Body"] == b"x"
            assert mm.calls.filter(operation="PutObject")

    Observability options (keyword-only):

    * ``telemetry`` – ``None`` (default): emit OpenTelemetry spans when
      ``opentelemetry-api`` is installed; ``False``: never; ``True``: warn if
      it is missing; or a ``TracerProvider`` to use instead of the global one.
    * ``capture_payloads`` – attach request parameters to spans (off by default).
    * ``journal_size`` – how many calls :attr:`calls` keeps.
    * ``strict`` – ``True`` or a list of providers: no made-up answers (see
      :meth:`~mockmesh.core.fallback.FallbackConfig.is_strict`).
    * ``record`` – a rules file to replay from and record new real responses into
      (see :mod:`mockmesh.core.recording`); :attr:`recording` gives access to it.
    """

    def __init__(
        self,
        config_path: Optional[str | Path] = None,
        storage_path: Optional[str | Path] = None,
        log_level: int = logging.INFO,
        console_log: bool = False,
        json_console: bool = True,
        plugins: Optional[list] = None,
        responses_path: Optional[str | Path] = None,
        fallback_mode: str = "mock",
        on_intercept_error: Optional[Callable[..., Any]] = None,
        *,
        providers: Optional[Iterable[str]] = None,
        persist: bool = True,
        telemetry: Any = None,
        capture_payloads: bool = False,
        journal_size: int = 1000,
        strict: Any = False,
        record: Optional[str | Path] = None,
    ) -> None:
        self._project_dir = Path(storage_path) if storage_path else Path.cwd() / ".mockmesh"
        self._ephemeral = not persist
        workspace = Path(tempfile.mkdtemp(prefix="mockmesh-")) if self._ephemeral else self._project_dir

        self._log_dir = workspace / "logs"
        configure_logging(level=log_level, console_log=console_log,
                          json_console=json_console, log_dir=self._log_dir)
        self._log = get_logger("engine")

        self._config_path = Path(config_path) if config_path else None
        self._responses_path = Path(responses_path) if responses_path else None
        self._response_engine = ResponseEngine()
        self._storage = StorageManager(workspace=workspace)
        self._fallback_config = FallbackConfig(mode=fallback_mode, on_intercept_error=on_intercept_error,
                                               strict=strict)
        self._custom_handlers: Dict[Tuple[str, str], Callable[..., Any]] = {}
        self._recorder = Recorder(journal_size=journal_size, telemetry=telemetry,
                                  capture_payloads=capture_payloads)
        self._recording = Recording(record) if record else None
        self._faults = FaultRegistry()
        self._pipeline = Pipeline(handlers=self._custom_handlers, rules=lambda: self._response_engine.resolver,
                                  fallback=self._fallback_config, recorder=self._recorder,
                                  recording=self._recording, faults=self._faults)
        self._activation_config: Dict[str, Any] = {}
        self._flat_config: Dict[str, Any] = {}
        self._active = False

        self._registry = PluginRegistry()
        self._registry.owner = self
        staged = PluginRegistry._instance
        if staged is not None and staged.owner is None:  # plugins registered before the engine existed
            for p in staged.plugins:
                self._registry.register(p)

        if plugins is not None:
            for p in plugins:
                self._registry.register(p)
        else:
            wanted = list(providers) if providers is not None else detect_available_providers()
            unknown = [n for n in wanted if n not in PROVIDERS_BY_NAME]
            if unknown:
                raise ValueError(f"Unknown provider(s) {unknown}; choose from {list(PROVIDERS_BY_NAME)}")
            for provider in PROVIDERS:  # keep activation order
                if provider.name in wanted:
                    self._load_builtin(provider.name)
        self._active_providers = [p.name for p in self._registry.plugins]

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> "MockMeshEngine":
        if self._active:
            self._log.warning("MockMesh already active – start() ignored")
            return self

        try:
            loader = ConfigLoader(user_config_path=self._config_path, responses_folder=self._responses_folder(),
                                  recording_path=self._recording.path if self._recording else None)
            plugins = self._registry.plugins
            rules = loader.load(known_sections={
                p.name: getattr(p, "rule_fields", None) for p in plugins if p.name not in _BUILTIN_NAMES})
        except Exception:
            if self._ephemeral:  # nothing started – don't leak the temporary workspace
                close_file_logging(self._log_dir)
                self._storage.destroy()
            raise
        self._response_engine.load(rules)
        self._faults.add_rules({s: [r for r in rules.rules(s) if r.get("_tier") == "user"] for s in rules.sections})
        self._storage.initialize()
        extra_defaults = {p.name: p.defaults_path for p in plugins if getattr(p, "defaults_path", None)}
        self._activation_config = {
            "storage": self._storage,
            "provider_defaults": loader.load_provider_defaults(extra_defaults),
            "fallback_config": self._fallback_config,
            "custom_handlers": self._custom_handlers,
            "pipeline": self._pipeline,
            "response_engine": self._response_engine,
        }
        self._flat_config = loader.load_flat()

        PluginRegistry._instance = self._registry
        for plugin in self._registry.plugins:
            self._activate(plugin)
        self._active = True
        self._log.info("MockMesh started", extra={
            "mm_providers": self.active_providers,
            "mm_config": str(self._config_path or "built-in defaults"),
            "mm_workspace": str(self._storage.workspace),
        })
        return self

    def stop(self) -> None:
        if not self._active:
            return
        for plugin in reversed(self._registry.plugins):
            try:
                plugin.deactivate()
            except Exception:  # pragma: no cover – never leave other patches installed
                self._log.exception("Plugin deactivation failed", extra={"mm_plugin": plugin.name})
        self._storage.close()
        self._active = False
        self._log.info("MockMesh stopped")
        if self._ephemeral:
            close_file_logging(self._log_dir)
            self._storage.destroy()

    def reset(self) -> None:
        """Forget all stored state (objects, items, messages …) and the call journal."""
        self._storage.reset()
        self._recorder.journal.clear()
        for plugin in self._registry.plugins:
            reset = getattr(plugin, "reset", None)
            if callable(reset):
                reset()
        self._log.info("MockMesh state reset")

    def __enter__(self) -> "MockMeshEngine":
        return self.start()

    def __exit__(self, *_: object) -> None:
        self.stop()

    @property
    def is_active(self) -> bool:
        return self._active

    # ------------------------------------------------------------------
    # Plugins
    # ------------------------------------------------------------------

    def add_plugin(self, plugin: Any) -> None:
        """Register a plugin; it is activated immediately if the engine is running."""
        self._registry.register(plugin)
        if plugin.name not in self._active_providers:
            self._active_providers.append(plugin.name)
        if self._active:
            self._activate(plugin)

    def _load_builtin(self, name: str) -> None:
        try:
            plugin_cls = PROVIDERS_BY_NAME[name].load_plugin_class()
        except ImportError as exc:
            self._log.warning("Provider skipped – client library not importable",
                              extra={"mm_provider": name, "mm_error": str(exc)})
            return
        self._registry.register(plugin_cls(self._response_engine))

    def _activate(self, plugin: Any) -> None:
        try:
            if isinstance(plugin, BasePlugin):
                plugin.activate(self._flat_config, **self._activation_config)
            else:  # structural (InterceptorProtocol) plugin with the original keyword set
                legacy = {k: v for k, v in self._activation_config.items() if k not in ("pipeline", "response_engine")}
                plugin.activate(self._flat_config, **legacy)
        except Exception as exc:
            self._log.exception("Plugin activation failed – provider disabled", extra={"mm_plugin": plugin.name})
            warnings.warn(f"MockMesh: could not activate the {plugin.name!r} interceptor: {exc}",
                          RuntimeWarning, stacklevel=3)
            if plugin.name in self._active_providers:
                self._active_providers.remove(plugin.name)

    # ------------------------------------------------------------------
    # Custom behaviour
    # ------------------------------------------------------------------

    def register_handler(self, provider: str, operation: str,
                         handler_fn: Optional[Callable[..., Any]] = None) -> Any:
        """Override one operation. Usable directly or as a decorator.

        ``operation`` may be an exact name (``"GetObject"`` or ``"s3.GetObject"``)
        or a glob (``"s3.*"``). Return ``None`` from the handler to fall back to
        the built-in behaviour; AWS handlers may return a plain dict.
        """
        def _register(fn: Callable[..., Any]) -> Callable[..., Any]:
            self._custom_handlers[(provider, operation)] = fn
            self._log.info("Custom handler registered", extra={"mm_provider": provider, "mm_operation": operation})
            return fn

        return _register if handler_fn is None else _register(handler_fn)

    def inject_fault(
        self, provider: str, operation: str = "*", *, match: Optional[Dict[str, Any]] = None,
        status: Optional[int] = None, body: Any = None, headers: Optional[Dict[str, str]] = None,
        exception: Any = None, message: str = "", rate: float = 1.0, times: Optional[int] = None,
        after: int = 0, delay_ms: float = 0, seed: Optional[int] = None,
    ) -> Fault:
        """Make matching calls slow or fail (see :mod:`mockmesh.core.faults`).

        ``operation`` is matched like :meth:`register_handler` (``"s3.GetObject"``,
        ``"GET https://api.example.com/*"``, ``"SELECT"`` …); ``match`` like rule fields.
        Give ``status`` (and ``body`` / ``headers``) for an error response, ``exception``
        to raise, or only ``delay_ms`` for latency. ``rate`` / ``times`` / ``after`` /
        ``seed`` choose which calls are faulted. Returns the :class:`Fault`
        (``fault.injected``, ``fault.remove()``).
        """
        response = None
        if status is not None or body is not None or headers:
            response = {"status": int(status if status is not None else 500)}
            if body is not None:
                response["body"] = body
            if headers:
                response["headers"] = dict(headers)
        fault = self._faults.add(Fault(provider=provider, operation=operation, match=dict(match or {}),
                                       response=response, exception=exception, message=message, rate=rate,
                                       times=times, after=after, delay_ms=delay_ms, seed=seed))
        self._log.info("Fault registered", extra={"mm_provider": provider, "mm_operation": operation})
        return fault

    def clear_faults(self) -> None:
        """Remove every injected fault (including those from config rules)."""
        self._faults.clear()

    @property
    def faults(self) -> FaultRegistry:
        return self._faults

    def unregister_handler(self, provider: str, operation: str) -> None:
        self._custom_handlers.pop((provider, operation), None)

    def register_fallback(self, provider: str, fallback_fn: Callable[..., Any]) -> None:
        """Call ``fallback_fn(provider, operation, exc)`` when ``provider``'s interceptor fails."""
        previous = self._fallback_config.on_intercept_error

        def _chained(prov: str, op: str, exc: Exception) -> Any:
            if prov == provider:
                result = fallback_fn(prov, op, exc)
                if result is not None:
                    return result
            return previous(prov, op, exc) if previous is not None else None

        self._fallback_config.on_intercept_error = _chained
        self._log.info("Provider fallback registered", extra={"mm_provider": provider})

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    @property
    def response_engine(self) -> ResponseEngine:
        return self._response_engine

    @property
    def recording(self) -> Optional[Recording]:
        """The ``record=`` file (``recording.recorded`` lists this run's new rules), or ``None``."""
        return self._recording

    @property
    def calls(self) -> CallJournal:
        """Recent intercepted calls: ``engine.calls.filter(provider="aws", operation="PutObject")``."""
        return self._recorder.journal

    @property
    def pipeline(self) -> Pipeline:
        return self._pipeline

    @property
    def telemetry_enabled(self) -> bool:
        """Whether calls are reported as OpenTelemetry spans."""
        return self._recorder.telemetry_enabled

    @property
    def storage(self) -> StorageManager:
        return self._storage

    @property
    def workspace(self) -> Path:
        return self._storage.workspace

    @property
    def active_providers(self) -> List[str]:
        return list(self._active_providers)

    @property
    def fallback_config(self) -> FallbackConfig:
        return self._fallback_config

    @property
    def plugins(self) -> List[Any]:
        return self._registry.plugins

    def _responses_folder(self) -> Optional[Path]:
        if self._responses_path is not None:
            if self._responses_path.is_dir():
                return self._responses_path
            self._log.warning("responses_path is not a directory – ignored",
                              extra={"mm_path": str(self._responses_path)})
        if self._project_dir.is_dir() and any(self._project_dir.glob("*.json")):
            return self._project_dir
        return None

    def __repr__(self) -> str:  # pragma: no cover
        state = "active" if self._active else "stopped"
        return f"<MockMeshEngine {state} providers={self._active_providers} workspace={self.workspace}>"
