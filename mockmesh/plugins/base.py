from __future__ import annotations

from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ClassVar,
    Dict,
    FrozenSet,
    List,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    runtime_checkable,
)

from mockmesh.core.call import Call
from mockmesh.core.fallback import FallbackConfig
from mockmesh.core.pipeline import Pipeline

if TYPE_CHECKING:
    from mockmesh.config.resolver import ConfigResolver, Resolution
    from mockmesh.response.engine import ResponseEngine
    from mockmesh.storage.manager import StorageManager

_MISSING = object()


@runtime_checkable
class InterceptorProtocol(Protocol):
    """Structural interface for third-party plugins that don't subclass BasePlugin."""

    name: str

    def activate(self, config: dict, **kwargs: Any) -> None: ...

    def deactivate(self) -> None: ...

    def is_active(self) -> bool: ...


class Patcher:
    """Records monkey-patches so they can be undone exactly, in reverse order.

    Restoring puts back the *raw* attribute (e.g. the ``classmethod`` object
    from a class ``__dict__``), and deletes attributes that did not exist on
    the target before patching (e.g. an inherited ``__new__``).
    """

    def __init__(self) -> None:
        self._saved: List[Tuple[Any, str, Any]] = []

    def patch(self, target: Any, attr: str, replacement: Any) -> Any:
        """Replace ``target.attr`` and return the previous (callable) value."""
        current = getattr(target, attr, None)
        if isinstance(target, type):
            raw = target.__dict__.get(attr, _MISSING)
        else:
            raw = getattr(target, attr, _MISSING)
        self._saved.append((target, attr, raw))
        setattr(target, attr, replacement)
        return current

    def restore_all(self) -> None:
        while self._saved:
            target, attr, raw = self._saved.pop()
            try:
                if raw is _MISSING:
                    delattr(target, attr)
                else:
                    setattr(target, attr, raw)
            except (AttributeError, TypeError):
                pass

    def __bool__(self) -> bool:
        return bool(self._saved)


class BasePlugin:
    """Base class for interceptors (built-in and third-party).

    A plugin is an *adapter*: :meth:`patch` hooks a client library and turns
    each library call into a :class:`~mockmesh.core.call.Call` answered by
    :meth:`intercept`. Custom handlers, user rules, the fallback policy and
    recording (journal, log, OpenTelemetry) are applied there – identically
    for every provider.

    Class attributes a plugin may set:

    * ``name`` – provider name, also the rules section (``{"<name>": {"rules": [...]}}``)
      and the ``register_handler(<name>, ...)`` key.
    * ``rule_fields`` – the ``match`` fields its calls expose (enables validation
      of its rules; ``None`` accepts anything).
    * ``defaults_path`` – a JSON file of built-in defaults, available as
      ``self.defaults`` and overridable by ``<responses_path>/<name>.json``.

    Plugins written against the original API, which override
    :meth:`activate` / :meth:`deactivate` directly, keep working.
    """

    name: str = "base"
    rule_fields: ClassVar[Optional[FrozenSet[str]]] = None
    defaults_path: ClassVar[Optional[Path]] = None

    def __init__(self, response_engine: Optional["ResponseEngine"] = None) -> None:
        self._owns_response_engine = response_engine is None
        if response_engine is None:
            from mockmesh.response.engine import ResponseEngine

            response_engine = ResponseEngine()
        self.response_engine = response_engine
        self.storage: Optional["StorageManager"] = None
        self.fallback_config: Optional["FallbackConfig"] = None
        self.custom_handlers: Dict[Tuple[str, str], Callable[..., Any]] = {}
        self.defaults: dict = {}
        self._pipeline: Optional[Pipeline] = None
        self._active = False
        self._patches = Patcher()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def activate(
        self,
        config: dict,
        *,
        storage: Optional["StorageManager"] = None,
        provider_defaults: Optional[dict] = None,
        fallback_config: Optional["FallbackConfig"] = None,
        custom_handlers: Optional[dict] = None,
        pipeline: Optional[Pipeline] = None,
        response_engine: Optional["ResponseEngine"] = None,
        **kwargs: Any,
    ) -> None:
        if self._active:
            return
        self.storage = storage
        self.fallback_config = fallback_config
        self.custom_handlers = custom_handlers if custom_handlers is not None else {}
        if response_engine is not None and self._owns_response_engine:
            self.response_engine = response_engine  # share the engine's rules
        if provider_defaults is not None:
            self.defaults = provider_defaults.get(self.name, self.defaults) or {}
        self._pipeline = pipeline
        self.patch()
        self._active = True

    def deactivate(self) -> None:
        if not self._active:
            return
        try:
            self.unpatch()
        finally:
            self._patches.restore_all()
            self._active = False

    def patch(self) -> None:
        """Install monkey-patches. Use ``self._patches.patch(...)`` so they are undone automatically."""

    def unpatch(self) -> None:
        """Extra teardown beyond restoring patches (optional)."""

    def reset(self) -> None:
        """Forget in-memory state (called by ``engine.reset()``)."""

    def is_active(self) -> bool:
        return self._active

    # ------------------------------------------------------------------
    # Helpers for subclasses
    # ------------------------------------------------------------------

    @property
    def storage_ready(self) -> bool:
        return self.storage is not None and self.storage.ready

    @property
    def strict(self) -> bool:
        """Strict mode is on for this provider (see :meth:`FallbackConfig.is_strict`)."""
        return bool(self.fallback_config is not None and self.fallback_config.is_strict(self.name))

    @property
    def rules(self) -> "ConfigResolver":
        return self.response_engine.resolver

    @property
    def pipeline(self) -> Pipeline:
        if self._pipeline is None:  # plugin used without an engine
            self._pipeline = Pipeline(handlers=self.custom_handlers, rules=lambda: self.response_engine.resolver,
                                      fallback=self.fallback_config or FallbackConfig())
        return self._pipeline

    def intercept(
        self,
        operation: str,
        handler: Callable[..., Any],
        *args: Any,
        original: Optional[Callable[..., Any]] = None,
        original_args: tuple = (),
        original_kwargs: Optional[dict] = None,
        generic: Any = None,
        aliases: Tuple[str, ...] = (),
        adapt: Optional[Callable[[Any], Any]] = None,
        context: Optional[dict] = None,
        call: Optional[Call] = None,
        from_rule: Optional[Callable[["Resolution"], Any]] = None,
        rule_section: Optional[str] = None,
        rule_also: Sequence[str] = (),
        record_when: Optional[Callable[[Any], bool]] = None,
    ) -> Any:
        """Answer one library call through the shared pipeline.

        ``handler(*args)`` is the built-in behaviour. ``from_rule`` converts a
        matching *user* rule into the library's native result; when omitted,
        user rules are left to ``handler``. ``record_when(result)`` returning
        ``False`` keeps the call out of the journal (e.g. a poll without message).
        """
        if call is None:
            call = Call(provider=self.name, operation=operation, aliases=tuple(aliases),
                        context=dict(context or {}), fields={"operation": operation})
        else:
            call.aliases = tuple(call.aliases) + tuple(a for a in aliases if a not in call.aliases)
            if context:
                call.context = {**context, **call.context}
        return self.pipeline.run(
            call, handler, *args,
            original=original, original_args=original_args, original_kwargs=original_kwargs,
            generic=generic, adapt=adapt, from_rule=from_rule, rule_section=rule_section, rule_also=rule_also,
            record_when=record_when,
        )

    def __repr__(self) -> str:  # pragma: no cover
        return f"<{self.__class__.__name__} name={self.name!r} active={self._active}>"
