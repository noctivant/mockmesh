"""Fault injection: latency, errors and throttling on top of normal answers.

A fault matches calls like a handler (provider + operation pattern, globs
allowed) or like a rule (``match`` fields). Each matching call is either left
alone or *faulted*:

* ``delay_ms`` – wait before answering (latency only: the call is then answered
  as usual, unless the fault also has a response or exception);
* ``response`` – answer with this rule response instead (``status`` / ``body`` /
  ``headers``), converted to the client's native error – HTTP, Azure, GCP
  (REST and gRPC) and AWS (``{"Error": {"Code": …}}``);
* ``exception`` – raise it (an instance, a class, or a dotted path such as
  ``"redis.exceptions.ConnectionError"``) – for any provider.

Which matching calls are faulted: ``after`` lets the first N through, ``rate``
is the probability (``seed`` makes it reproducible), ``times`` caps how many
are faulted – e.g. ``times=2`` fails the first two attempts of a retry loop.

From Python: :func:`mockmesh.inject_fault`. From a config file: a rule with a
``"fault"`` key (``{"rate": …, "times": …, "after": …, "delay_ms": …,
"seed": …, "exception": "…", "message": "…"}``); it applies only when its
fault triggers, otherwise the rule is skipped.
"""
from __future__ import annotations

import fnmatch
import importlib
import random
import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

from mockmesh.core.logger import get_logger

if TYPE_CHECKING:
    from mockmesh.config.resolver import Resolution
    from mockmesh.core.call import Call

_log = get_logger("faults")

FAULT_KEYS = frozenset({"rate", "times", "after", "delay_ms", "seed", "exception", "message"})


@dataclass(eq=False)
class Fault:
    provider: str
    operation: str = "*"
    match: Dict[str, Any] = field(default_factory=dict)
    response: Optional[Dict[str, Any]] = None
    exception: Any = None
    message: str = ""
    rate: float = 1.0
    times: Optional[int] = None
    after: int = 0
    delay_ms: float = 0
    seed: Optional[int] = None
    origin: str = "api"  # "api" (inject_fault) or "config" (a rule's "fault" key)
    #: Matching calls seen / faulted so far.
    seen: int = 0
    injected: int = 0
    _registry: Optional["FaultRegistry"] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not 0.0 <= float(self.rate) <= 1.0:
            raise ValueError(f"fault rate must be between 0 and 1, got {self.rate!r}")
        self._random = random.Random(self.seed)
        self._lock = threading.Lock()

    # -- matching ------------------------------------------------------------

    def matches(self, call: "Call") -> bool:
        from mockmesh.config.resolver import rule_matches

        if call.provider != self.provider:
            return False
        if self.operation not in ("*", ""):
            names = [n for n in call.names if n]
            if not any(n == self.operation or fnmatch.fnmatchcase(n, self.operation) for n in names):
                return False
        return rule_matches(self.match, call.fields) if self.match else True

    def decide(self) -> bool:
        """Count a matching call; ``True`` if it is faulted."""
        with self._lock:
            self.seen += 1
            if self.seen <= self.after:
                return False
            if self.times is not None and self.injected >= self.times:
                return False
            if self.rate < 1.0 and self._random.random() >= self.rate:
                return False
            self.injected += 1
            return True

    # -- effect ----------------------------------------------------------------

    def error(self) -> Optional[BaseException]:
        exc = self.exception
        if exc is None:
            return None
        if isinstance(exc, str):
            module, _, name = exc.rpartition(".")
            exc = getattr(importlib.import_module(module or "builtins"), name)
        if isinstance(exc, type):
            exc = exc(self.message or f"MockMesh injected fault ({self.provider} {self.operation})")
        return exc

    def remove(self) -> None:
        if self._registry is not None:
            self._registry.remove(self)


class FaultRegistry:
    """The engine's active faults, checked first for every call."""

    def __init__(self) -> None:
        self._faults: List[Fault] = []
        self._lock = threading.Lock()

    def __iter__(self) -> Any:
        return iter(list(self._faults))

    def __len__(self) -> int:
        return len(self._faults)

    def add(self, fault: Fault) -> Fault:
        fault._registry = self
        with self._lock:
            self._faults.append(fault)
        return fault

    def remove(self, fault: Fault) -> None:
        with self._lock:
            if fault in self._faults:
                self._faults.remove(fault)

    def clear(self) -> None:
        with self._lock:
            self._faults.clear()

    def add_rules(self, sections: Dict[str, List[dict]]) -> None:
        """Faults from config rules with a ``"fault"`` key (replacing earlier config faults)."""
        with self._lock:
            self._faults = [f for f in self._faults if f.origin != "config"]
        for section, rules in sections.items():
            for rule in rules:
                spec = rule.get("fault") if isinstance(rule, dict) else None
                if isinstance(spec, dict):
                    self.add(Fault(provider=section, match=dict(rule.get("match") or {}),
                                   response=rule.get("response"), origin="config",
                                   **{k: v for k, v in spec.items() if k in FAULT_KEYS}))

    def apply(self, call: "Call", from_rule: Optional[Callable[["Resolution"], Any]]) -> Any:
        """Run the faults matching ``call``. Returns ``(True, answer)`` if a fault answered."""
        for fault in list(self._faults):
            if not fault.matches(call) or not fault.decide():
                continue
            call.fields["fault"] = fault.operation if fault.operation not in ("", "*") else "match"
            if fault.delay_ms:
                time.sleep(float(fault.delay_ms) / 1000.0)
            exc = fault.error()
            if exc is not None:
                from mockmesh.core.errors import mark_service_error

                call.source = "fault"
                _log.info("Fault injected", extra={"mm_provider": call.provider, "mm_operation": call.operation,
                                                   "mm_error": repr(exc)})
                raise mark_service_error(exc)
            if fault.response is not None:
                if from_rule is None:
                    _log.warning("Fault response ignored: this provider has no rule responses – use exception=",
                                 extra={"mm_provider": call.provider, "mm_operation": call.operation})
                    continue
                from mockmesh.config.resolver import Resolution, ResolutionTier

                call.source = "fault"
                _log.info("Fault injected", extra={"mm_provider": call.provider, "mm_operation": call.operation,
                                                   "mm_status": fault.response.get("status")})
                return True, from_rule(Resolution(ResolutionTier.USER, {"response": fault.response},
                                                  call.provider))
        return False, None
