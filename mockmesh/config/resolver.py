"""Rule matching – one matcher for every provider.

A rule is ``{"match": {...}, "response": {...}}``. Every key of ``match`` is
compared with the field of the same name of the intercepted call:

* ``url`` – glob against the full URL, ``url_contains`` – substring;
* ``method`` – case-insensitive, ``"*"`` matches anything;
* any other key (``service``, ``operation``, ``topic``, ``queue``, ``key`` …)
  – exact value or glob (``"Get*"``); ``"*"`` matches anything.

An empty ``match`` matches every call of the section. User rules (config
file, responses folder) always win over built-in default rules.
"""
from __future__ import annotations

import fnmatch
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from mockmesh.core.logger import get_logger

_log = get_logger("config.resolver")

URL_KEYS = frozenset({"url", "url_contains"})


class ResolutionTier(str, Enum):
    USER = "user"
    DEFAULT = "default"
    GENERIC = "generic"


@dataclass
class Resolution:
    tier: ResolutionTier
    rule: dict
    section: str = ""

    @property
    def response(self) -> dict:
        return self.rule.get("response", {}) or {}

    @property
    def status(self) -> int:
        return int(self.response.get("status", 200))

    @property
    def headers(self) -> dict:
        return self.response.get("headers", {}) or {}

    @property
    def body(self) -> Any:
        """``response.body`` – or the bytes of ``response.body_base64`` (binary responses)."""
        encoded = self.response.get("body_base64")
        if encoded is not None and "body" not in self.response:
            import base64

            return base64.b64decode(encoded)
        return self.response.get("body")

    def part(self, name: str) -> dict:
        """``response[name]`` (e.g. ``consume``), accepting the legacy ``<name>_response`` key."""
        return self.response.get(name) or self.rule.get(f"{name}_response") or {}


def _generic(section: str) -> Resolution:
    return Resolution(
        tier=ResolutionTier.GENERIC,
        section=section,
        rule={"response": {"status": 200, "headers": {},
                           "body": {"mocked": True, "source": "generic-fallback"}}},
    )


def rule_matches(match: Mapping[str, Any], fields: Mapping[str, Any]) -> bool:
    """Whether every key of ``match`` agrees with ``fields``."""
    for key, pattern in match.items():
        if key == "url_contains":
            url = fields.get("url")
            if url is None or str(pattern) not in str(url):
                return False
            continue
        if pattern in ("*", None):
            continue
        if key not in fields or fields[key] is None:
            return False
        value = str(fields[key])
        if key == "method":
            if str(pattern).upper() != value.upper():
                return False
        elif key == "url":
            if not fnmatch.fnmatch(value, str(pattern)):
                return False
        elif not _glob(pattern, value):
            return False
    return True


def _rule_tier(rule: dict) -> ResolutionTier:
    return ResolutionTier.USER if rule.get("_tier", "default") == "user" else ResolutionTier.DEFAULT


def _glob(pattern: Any, value: str) -> bool:
    if pattern in ("*", None):
        return True
    pattern = str(pattern)
    if pattern == value:
        return True
    return any(c in pattern for c in "*?[") and fnmatch.fnmatchcase(value or "", pattern)


class ConfigResolver:
    """The loaded rules, ``{section: [rule, ...]}``, and the matcher over them."""

    def __init__(self, rules: Dict[str, List[dict]]) -> None:
        self._rules = {section: list(rs) for section, rs in rules.items()}

    def rules(self, section: str) -> List[dict]:
        return list(self._rules.get(section, []))

    @property
    def sections(self) -> List[str]:
        return [s for s, rs in self._rules.items() if rs]

    # ------------------------------------------------------------------
    # The matcher
    # ------------------------------------------------------------------

    def match(
        self,
        section: str,
        fields: Mapping[str, Any],
        *,
        user_only: bool = False,
        also: Sequence[str] = (),
    ) -> Optional[Resolution]:
        """First rule of ``section`` (then of the ``also`` sections) matching ``fields``.

        Rules from the ``also`` sections are considered only if they match on
        a URL (so an ``http`` rule can answer an Azure request, but an Azure
        ``service`` rule never answers a plain HTTP call).
        """
        tiers = (ResolutionTier.USER,) if user_only else (ResolutionTier.USER, ResolutionTier.DEFAULT)
        sections = (section, *[s for s in also if s != section])
        for tier in tiers:
            for sec in sections:
                for rule in self._rules.get(sec, []):
                    if _rule_tier(rule) is not tier or "fault" in rule:  # faults are applied separately
                        continue
                    match = rule.get("match") or {}
                    if sec != section and not (URL_KEYS & match.keys()):
                        continue
                    if rule_matches(match, fields):
                        _log.debug("Rule matched", extra={
                            "mm_section": sec, "mm_tier": tier.value,
                            "mm_desc": rule.get("description", ""),
                            **{f"mm_{k}": v for k, v in fields.items() if isinstance(v, (str, int))}})
                        return Resolution(tier=tier, section=sec, rule=rule)
        return None

    # ------------------------------------------------------------------
    # Provider-specific shortcuts (kept for compatibility)
    # ------------------------------------------------------------------

    def resolve_http(self, url: str, method: str, **ctx: Any) -> Resolution:
        """``http`` rules plus URL-based ``azure``/``gcp`` rules."""
        return self.match("http", http_fields(url, method), also=("azure", "gcp")) or _generic("http")

    def resolve_aws(self, service: str, operation: str, **ctx: Any) -> Resolution:
        return self.match("aws", {"service": service, "operation": operation}) or _generic("aws")

    def resolve_gcp(self, service: str, operation: str, **ctx: Any) -> Resolution:
        return self.match("gcp", {"service": service, "operation": operation}) or _generic("gcp")

    def resolve_azure(self, service: str, operation: str, **ctx: Any) -> Resolution:
        return self.match("azure", {"service": service, "operation": operation}) or _generic("azure")

    def resolve_kafka(self, topic: str, **ctx: Any) -> Tuple[Resolution, dict]:
        """``ctx`` adds match fields such as ``operation`` ("produce"/"consume") and ``group``."""
        res = self.match("kafka", {"topic": topic, **{k: v for k, v in ctx.items() if v is not None}})
        return (res, res.rule) if res else (Resolution(ResolutionTier.GENERIC, {}, "kafka"), {})

    def resolve_rabbitmq(self, queue: str = "", exchange: str = "", **ctx: Any) -> Tuple[Resolution, dict]:
        """``ctx`` adds match fields such as ``routing_key``."""
        res = self.match("rabbitmq", {"queue": queue, "exchange": exchange,
                                      **{k: v for k, v in ctx.items() if v is not None}})
        return (res, res.rule) if res else (Resolution(ResolutionTier.GENERIC, {}, "rabbitmq"), {})

    def match_url(self, section: str, url: str, method: str) -> Optional[Resolution]:
        """First URL rule of ``section`` matching the request (user rules first)."""
        res = self.match(section, http_fields(url, method))
        return res if res is not None and URL_KEYS & (res.rule.get("match") or {}).keys() else None

    def match_service(self, section: str, service: str, operation: str) -> Optional[Resolution]:
        return self.match(section, {"service": service, "operation": operation})

    @staticmethod
    def _ordered(rules: Iterable[dict]) -> List[dict]:
        rules = list(rules)
        return ([r for r in rules if _rule_tier(r) is ResolutionTier.USER]
                + [r for r in rules if _rule_tier(r) is not ResolutionTier.USER])


def http_fields(url: str, method: str) -> Dict[str, str]:
    from urllib.parse import urlsplit

    try:
        parts = urlsplit(url)
        host, path = (parts.hostname or ""), parts.path
    except ValueError:
        host, path = "", ""
    return {"url": url, "method": method.upper(), "host": host, "path": path}
