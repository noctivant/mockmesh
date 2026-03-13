"""
mockmesh.config.resolver
~~~~~~~~~~~~~~~~~~~~~~~~
Three-tier configuration resolution with explicit fallback semantics.

Resolution order (first match wins):
  Tier 1 – Dynamic handlers  registered at runtime via
            :meth:`~mockmesh.response.engine.ResponseEngine.register_dynamic`.
  Tier 2 – User config       loaded from the developer-supplied JSON file.
  Tier 3 – Default config    bundled inside ``mockmesh/config/defaults/``.
  Tier 4 – Generic fallback  hard-coded safety net so a call *always* gets a
            response.

Keeping user and default rule sets **separate** (rather than pre-merging them)
means every resolution attempt is fully traceable and the tier that supplied
the response is reported in the structured log.

Config section schema (same for all tiers)::

    {
      "<section>": {          # "http", "aws", "kafka", "rabbitmq", …
        "rules": [
          {
            "match":    { … },
            "response": { "status": int, "headers": {…}, "body": any },
            "description": "optional human label"
          }
        ]
      }
    }
"""

from __future__ import annotations

import fnmatch
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

from mockmesh.core.logger import get_logger

_log = get_logger("config.resolver")


# ---------------------------------------------------------------------------
# Resolution result
# ---------------------------------------------------------------------------

class ResolutionTier(str, Enum):
    DYNAMIC = "dynamic"
    USER    = "user"
    DEFAULT = "default"
    GENERIC = "generic"


@dataclass
class Resolution:
    """Carries a resolved rule + metadata about which tier supplied it."""
    tier:     ResolutionTier
    rule:     dict
    section:  str = ""

    @property
    def response(self) -> dict:
        return self.rule.get("response", {})

    @property
    def status(self) -> int:
        return self.response.get("status", 200)

    @property
    def headers(self) -> dict:
        return self.response.get("headers", {})

    @property
    def body(self) -> Any:
        return self.response.get("body")


# ---------------------------------------------------------------------------
# ConfigResolver
# ---------------------------------------------------------------------------

class ConfigResolver:
    """Stateful resolver that keeps user and default rule sets separate.

    Args:
        user_rules:    Rule lists keyed by section, loaded from the user file.
        default_rules: Rule lists keyed by section, loaded from bundled defaults.
    """

    def __init__(
        self,
        user_rules: Dict[str, List[dict]],
        default_rules: Dict[str, List[dict]],
    ) -> None:
        self._user    = user_rules
        self._default = default_rules
        self._dynamic: Dict[str, Callable[..., dict]] = {}

    # ------------------------------------------------------------------
    # Dynamic handler management
    # ------------------------------------------------------------------

    def register_dynamic(self, match_key: str, handler: Callable[..., dict]) -> None:
        """Register a runtime callback.

        Args:
            match_key: ``"<METHOD> <url_pattern>"`` key.
            handler:   ``(**ctx) -> {"status": int, "body": any}``
        """
        self._dynamic[match_key] = handler
        _log.debug("Dynamic handler registered", extra={"mm_match_key": match_key})

    # ------------------------------------------------------------------
    # Public resolution helpers
    # ------------------------------------------------------------------

    def resolve_http(self, url: str, method: str, **ctx: Any) -> Resolution:
        """Resolve an HTTP/HTTPS/Azure call through all tiers.

        Args:
            url:    Full request URL.
            method: HTTP verb.

        Returns:
            :class:`Resolution` from the winning tier.
        """
        # Tier 1 – dynamic
        for key, handler in self._dynamic.items():
            parts = key.split(" ", 1)
            if len(parts) == 2:
                dyn_method, dyn_url = parts
                if (dyn_method in ("*", method.upper())) and fnmatch.fnmatch(url, dyn_url):
                    result = handler(url=url, method=method, **ctx)
                    _log.debug("HTTP resolved via dynamic handler",
                               extra={"mm_url": url, "mm_method": method, "mm_key": key})
                    return Resolution(
                        tier=ResolutionTier.DYNAMIC,
                        section="dynamic",
                        rule={"response": result},
                    )

        # Tiers 2 & 3 – user then default, scanning http + azure sections
        for tier_label, rule_store in (
            (ResolutionTier.USER,    self._user),
            (ResolutionTier.DEFAULT, self._default),
        ):
            for section in ("http", "azure"):
                for rule in rule_store.get(section, []):
                    if _match_http(rule.get("match", {}), url, method):
                        _log.debug(
                            "HTTP rule matched",
                            extra={"mm_tier": tier_label, "mm_url": url,
                                   "mm_method": method, "mm_section": section,
                                   "mm_desc": rule.get("description", "")},
                        )
                        return Resolution(tier=tier_label, section=section, rule=rule)

        # Tier 4 – generic
        _log.warning("HTTP: no rule in any tier – using generic fallback",
                     extra={"mm_url": url, "mm_method": method})
        return Resolution(
            tier=ResolutionTier.GENERIC,
            section="http",
            rule={"response": {"status": 200, "headers": {}, "body": {"mocked": True, "source": "generic-fallback"}}},
        )

    def resolve_aws(self, service: str, operation: str, **ctx: Any) -> Resolution:
        """Resolve an AWS call through all tiers."""
        for tier_label, rule_store in (
            (ResolutionTier.USER,    self._user),
            (ResolutionTier.DEFAULT, self._default),
        ):
            for rule in rule_store.get("aws", []):
                m = rule.get("match", {})
                if m.get("service", "*") in ("*", service) and m.get("operation", "*") in ("*", operation):
                    _log.debug("AWS rule matched",
                               extra={"mm_tier": tier_label, "mm_service": service,
                                      "mm_operation": operation})
                    return Resolution(tier=tier_label, section="aws", rule=rule)

        _log.warning("AWS: no rule – generic fallback",
                     extra={"mm_service": service, "mm_operation": operation})
        return Resolution(
            tier=ResolutionTier.GENERIC, section="aws",
            rule={"response": {"status": 200, "body": {"mocked": True, "source": "generic-fallback"}}},
        )

    def resolve_kafka(self, topic: str, **ctx: Any) -> tuple[Resolution, dict]:
        """Resolve a Kafka call. Returns (Resolution, raw_rule_dict)."""
        for tier_label, rule_store in (
            (ResolutionTier.USER,    self._user),
            (ResolutionTier.DEFAULT, self._default),
        ):
            for rule in rule_store.get("kafka", []):
                t = rule.get("match", {}).get("topic", "*")
                if t in ("*", topic):
                    _log.debug("Kafka rule matched",
                               extra={"mm_tier": tier_label, "mm_topic": topic})
                    return Resolution(tier=tier_label, section="kafka",
                                      rule=rule.get("response", {})), rule

        return Resolution(tier=ResolutionTier.GENERIC, section="kafka",
                          rule={}), {}

    def resolve_rabbitmq(self, queue: str = "", exchange: str = "", **ctx: Any) -> tuple[Resolution, dict]:
        """Resolve a RabbitMQ call. Returns (Resolution, raw_rule_dict)."""
        for tier_label, rule_store in (
            (ResolutionTier.USER,    self._user),
            (ResolutionTier.DEFAULT, self._default),
        ):
            for rule in rule_store.get("rabbitmq", []):
                m = rule.get("match", {})
                if m.get("queue", "*") in ("*", queue) and m.get("exchange", "*") in ("*", exchange):
                    _log.debug("RabbitMQ rule matched",
                               extra={"mm_tier": tier_label, "mm_queue": queue,
                                      "mm_exchange": exchange})
                    return Resolution(tier=tier_label, section="rabbitmq", rule=rule), rule

        return Resolution(tier=ResolutionTier.GENERIC, section="rabbitmq",
                          rule={}), {}


# ---------------------------------------------------------------------------
# Internal matcher
# ---------------------------------------------------------------------------

def _match_http(match: dict, url: str, method: str) -> bool:
    rule_method = match.get("method", "*")
    if rule_method != "*" and rule_method.upper() != method.upper():
        return False
    if "url" in match:
        pattern = match["url"]
        if pattern != "*" and not fnmatch.fnmatch(url, pattern):
            return False
    if "url_contains" in match:
        if match["url_contains"] not in url:
            return False
    return True
