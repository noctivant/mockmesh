"""The single path every intercepted call takes, whatever the provider.

::

    adapter ──Call──► 0. faults            (inject_fault / "fault" rules: latency, errors)
                      1. custom handler   (register_handler)
                      2. user rule         (config file / responses folder / recording)
                      ·  recording on: the real service answers, and the answer is saved as a rule
                      3. emulator          (stored state → built-in defaults → generic answer)
                      ✗  on failure: on_intercept_error / register_fallback, then the
                         fallback mode – "mock" (generic answer), "passthrough" (real
                         service) or "error" (raise InterceptError)

Strict mode (``initialize(strict=True)`` or a list of providers) never makes an
answer up: a generic answer raises UnknownOperationError, and a failing
handler or emulator raises InterceptError whatever the fallback mode.
            ◄─native─ adapter converts the answer to the client library's type

Every step is observed by the :class:`~mockmesh.core.recorder.Recorder`
(call journal, log line, OpenTelemetry span). Adapters only translate between
a library and :class:`~mockmesh.core.call.Call`; they never re-implement any
of the steps above.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Sequence, Tuple, Union

from mockmesh.core.call import Call, Reply, _current
from mockmesh.core.errors import InterceptError, UnknownOperationError, is_service_error
from mockmesh.core.fallback import FallbackConfig, call_flexibly, find_custom_handler
from mockmesh.core.logger import get_logger
from mockmesh.core.recorder import Recorder

if TYPE_CHECKING:
    from mockmesh.config.resolver import ConfigResolver, Resolution
    from mockmesh.core.faults import FaultRegistry
    from mockmesh.core.recording import Recording

_log = get_logger("pipeline")

RulesSource = Union["ConfigResolver", Callable[[], "ConfigResolver"], None]


class Pipeline:
    def __init__(
        self,
        *,
        handlers: Optional[Dict[Tuple[str, str], Callable[..., Any]]] = None,
        rules: RulesSource = None,
        fallback: Optional[FallbackConfig] = None,
        recorder: Optional[Recorder] = None,
        recording: Optional["Recording"] = None,
        faults: Optional["FaultRegistry"] = None,
    ) -> None:
        self.handlers = handlers if handlers is not None else {}
        self.recording = recording
        self.faults = faults
        self._rules = rules
        self.fallback = fallback or FallbackConfig()
        self.recorder = recorder or Recorder(telemetry=False)

    @property
    def rules(self) -> "ConfigResolver":
        from mockmesh.config.resolver import ConfigResolver

        source = self._rules() if callable(self._rules) else self._rules
        return source if source is not None else ConfigResolver({})

    # ------------------------------------------------------------------

    def run(
        self,
        call: Call,
        emulate: Callable[..., Any],
        *args: Any,
        original: Optional[Callable[..., Any]] = None,
        original_args: tuple = (),
        original_kwargs: Optional[dict] = None,
        generic: Any = None,
        adapt: Optional[Callable[[Any], Any]] = None,
        from_rule: Optional[Callable[["Resolution"], Any]] = None,
        rule_section: Optional[str] = None,
        rule_also: Sequence[str] = (),
        record_when: Optional[Callable[[Any], bool]] = None,
    ) -> Any:
        """Answer ``call``; ``emulate(*args)`` is the provider's built-in behaviour.

        ``record_when(result)`` decides afterwards whether the call is recorded –
        polling adapters use it so idle polls (no message) don't flood the
        journal, logs and traces.
        """
        token = _current.set(call)
        try:
            with self.recorder.observe(call, deferred=record_when is not None):
                try:
                    result = self._answer(call, emulate, args, original, original_args, original_kwargs or {},
                                          generic, adapt, from_rule, rule_section, rule_also)
                except Exception as exc:
                    if call.status is None and is_service_error(exc):
                        call.status = _error_status(exc)  # e.g. AwsServiceError("NoSuchKey", status=404)
                    raise
                if call.status is None:
                    call.status = _status_of(result)
                if record_when is not None:
                    call.record = bool(record_when(result))
                return result
        finally:
            _current.reset(token)

    def _answer(self, call: Call, emulate: Callable[..., Any], args: tuple,
                original: Optional[Callable[..., Any]], original_args: tuple, original_kwargs: dict,
                generic: Any, adapt: Optional[Callable[[Any], Any]],
                from_rule: Optional[Callable[["Resolution"], Any]],
                rule_section: Optional[str], rule_also: Sequence[str]) -> Any:
        mode = self.fallback.effective_mode(call.provider)
        strict = call.strict = self.fallback.is_strict(call.provider)
        extra = {"mm_provider": call.provider, "mm_operation": call.operation}

        # 0. injected faults
        if self.faults is not None and len(self.faults):
            faulted, answer = self.faults.apply(call, from_rule)
            if faulted:
                return answer

        # 1. custom handler
        handler = find_custom_handler(self.handlers, call.provider, call.names)
        if handler is not None:
            try:
                result = call_flexibly(handler, args, {}, call.context)
            except Exception as exc:
                if is_service_error(exc):
                    call.source = "handler"
                    raise  # a deliberate error response, not a handler failure
                if mode == "error" or strict:
                    call.source = "handler"
                    raise InterceptError(call.provider, call.operation, exc) from exc
                _log.warning("Custom handler failed – using built-in behaviour",
                             extra={**extra, "mm_error": repr(exc)})
            else:
                if result is not None:
                    call.source = "handler"
                    return adapt(result) if adapt else result

        # 2. user rule
        if from_rule is not None:
            resolution = self.rules.match(rule_section or call.provider, call.fields,
                                          user_only=True, also=rule_also)
            if resolution is not None:
                call.source = "rule"
                return from_rule(resolution)

        # recording: the real service answers; the answer is kept as a rule
        if self.recording is not None and original is not None:
            plan = self.recording.plan(call)
            if plan is not None:
                call.source = "recorded" if plan == "record" else "passthrough"
                return self.recording.run(call, plan, original, original_args, original_kwargs)

        # 3. emulator
        try:
            result = emulate(*args)
        except Exception as exc:
            if is_service_error(exc):
                call.source = call.source or "emulator"
                raise
            return self._fallback(call, exc, mode, original, original_args, original_kwargs, generic, strict)
        if not call.source:
            call.source = "emulator"
        if strict and call.source == "generic":
            raise UnknownOperationError(call.provider, call.operation)
        return result

    def _fallback(self, call: Call, exc: Exception, mode: str, original: Optional[Callable[..., Any]],
                  original_args: tuple, original_kwargs: dict, generic: Any, strict: bool = False) -> Any:
        extra = {"mm_provider": call.provider, "mm_operation": call.operation, "mm_error": repr(exc),
                 "mm_fallback_mode": mode}
        _log.warning("Interceptor error", extra=extra)
        call.fields["emulator_error"] = repr(exc)

        callback = self.fallback.on_intercept_error
        if callback is not None:
            try:
                result = callback(call.provider, call.operation, exc)
            except Exception as cb_exc:  # pragma: no cover – defensive
                _log.warning("on_intercept_error callback raised", extra={"mm_error": repr(cb_exc)})
            else:
                if result is not None:
                    call.source = "fallback-callback"
                    return result

        if mode == "passthrough":
            if original is not None:
                call.source = "passthrough"
                _log.info("Falling through to real service", extra=extra)
                return original(*original_args, **original_kwargs)
            _log.warning("Passthrough requested but no original function – returning generic mock", extra=extra)
        if mode == "error" or strict:
            call.source = call.source or "emulator"
            raise InterceptError(call.provider, call.operation, exc) from exc
        call.source = "generic"
        return generic


def _status_of(result: Any) -> Optional[int]:
    if isinstance(result, Reply):
        return result.status
    if isinstance(result, tuple) and len(result) == 2 and hasattr(result[0], "status_code"):
        result = result[0]  # botocore (http_response, parsed)
    status = getattr(result, "status_code", None)
    return status if isinstance(status, int) else None


def _error_status(exc: BaseException) -> Optional[int]:
    """HTTP-style status carried by a service error (``AwsServiceError.status``, ``status_code`` …)."""
    for attr in ("status", "status_code"):
        value = getattr(exc, attr, None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    return None
