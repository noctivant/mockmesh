"""Validation of rule documents.

A typo in a rule used to be silently ignored – or worse, a rule without a
``match`` matched *every* call. Rules from user files are now checked when the
engine starts and all problems are reported at once as :class:`ConfigError`::

    mock_config.json: http.rules[2]: unknown key 'macth' (did you mean 'match'?)

Run the same check from the command line with
``python -m mockmesh validate mock_config.json``.
"""
from __future__ import annotations

import difflib
from typing import Any, Dict, FrozenSet, Iterable, List, Mapping, Optional

HTTP_FIELDS = frozenset({"url", "url_contains", "method", "host", "path"})

#: Fields each built-in provider exposes to rules. Plugins declare ``rule_fields``.
MATCH_FIELDS: Dict[str, FrozenSet[str]] = {
    "http": HTTP_FIELDS,
    "aws": frozenset({"service", "operation", "target"}),
    "azure": HTTP_FIELDS | {"service", "operation", "entity"},
    "gcp": HTTP_FIELDS | {"service", "operation"},
    "kafka": frozenset({"topic", "operation", "group"}),
    "rabbitmq": frozenset({"queue", "exchange", "routing_key"}),
    "sql": frozenset({"statement", "operation", "database", "driver"}),
    "mongodb": frozenset({"operation", "database", "collection"}),
    "redis": frozenset({"operation", "key", "db"}),
}

RULE_KEYS = frozenset({
    "match", "response", "fault", "description", "name", "id", "comment", "_tier",
    # legacy streaming layout: {"consume_response": {...}} next to "match"
    "consume_response", "produce_response", "publish_response",
})
RESPONSE_KEYS = frozenset({"status", "headers", "body", "body_base64", "consume", "produce", "publish"})
HTTP_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT", "*"})


def validate_rules(
    sections: Mapping[str, Any],
    *,
    source: str = "config",
    known_sections: Optional[Mapping[str, Optional[Iterable[str]]]] = None,
) -> List[str]:
    """Problems found in ``{section: [rule, ...]}`` (empty list = valid).

    ``known_sections`` maps section names to the match fields they accept
    (``None`` = accept any field). Defaults to the built-in providers.
    """
    known: Dict[str, Optional[FrozenSet[str]]] = dict(MATCH_FIELDS)
    for name, fields in (known_sections or {}).items():
        known[name] = frozenset(fields) if fields is not None else None

    problems: List[str] = []
    for section, rules in sections.items():
        where = f"{source}: {section}"
        if section not in known:
            problems.append(f"{where}: unknown section {section!r}{_suggest(section, known)}")
            continue
        if not isinstance(rules, list):
            problems.append(f"{where}: 'rules' must be a list")
            continue
        for i, rule in enumerate(rules):
            problems.extend(_check_rule(rule, f"{where}.rules[{i}]", known[section]))
    return problems


def _check_rule(rule: Any, where: str, fields: Optional[FrozenSet[str]]) -> List[str]:
    if not isinstance(rule, dict):
        return [f"{where}: a rule must be an object, got {type(rule).__name__}"]
    problems = [f"{where}: unknown key {k!r}{_suggest(k, RULE_KEYS)}"
                for k in rule if k not in RULE_KEYS]

    if "match" not in rule:
        problems.append(f"{where}: missing 'match' (use \"match\": {{}} to match every call)")
    elif not isinstance(rule["match"], dict):
        problems.append(f"{where}: 'match' must be an object")
    else:
        for key, value in rule["match"].items():
            if fields is not None and key not in fields:
                problems.append(f"{where}.match: unknown field {key!r}{_suggest(key, fields)}"
                                f" – expected one of {sorted(fields)}")
            elif value is not None and not isinstance(value, (str, int, float)):
                problems.append(f"{where}.match.{key}: expected a string, got {type(value).__name__}")
            elif key == "method" and str(value).upper() not in HTTP_METHODS:
                problems.append(f"{where}.match.method: {value!r} is not an HTTP method")

    has_legacy = any(k in rule for k in ("consume_response", "produce_response", "publish_response"))
    fault = rule.get("fault")
    if fault is not None:
        problems.extend(_check_fault(fault, f"{where}.fault"))
    response = rule.get("response")
    if response is None and not has_legacy and fault is None:  # a fault may only add latency / raise
        problems.append(f"{where}: missing 'response'")
    elif response is not None and not isinstance(response, dict):
        problems.append(f"{where}: 'response' must be an object")
    elif isinstance(response, dict):
        for key in response:
            if key not in RESPONSE_KEYS:
                problems.append(f"{where}.response: unknown key {key!r}{_suggest(key, RESPONSE_KEYS)}")
        status = response.get("status")
        if status is not None and (not isinstance(status, int) or isinstance(status, bool)
                                   or not 100 <= status <= 599):
            problems.append(f"{where}.response.status: expected an HTTP status code (100-599), got {status!r}")
        if "headers" in response and not isinstance(response["headers"], dict):
            problems.append(f"{where}.response.headers: must be an object")
    return problems


def _check_fault(fault: Any, where: str) -> List[str]:
    from mockmesh.core.faults import FAULT_KEYS

    if not isinstance(fault, dict):
        return [f"{where}: must be an object"]
    problems = [f"{where}: unknown key {k!r}{_suggest(k, FAULT_KEYS)}" for k in fault if k not in FAULT_KEYS]
    rate = fault.get("rate", 1)
    if not isinstance(rate, (int, float)) or isinstance(rate, bool) or not 0 <= rate <= 1:
        problems.append(f"{where}.rate: expected a number between 0 and 1, got {rate!r}")
    for key in ("times", "after", "seed"):
        value = fault.get(key)
        if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0):
            problems.append(f"{where}.{key}: expected a whole number >= 0, got {value!r}")
    delay = fault.get("delay_ms", 0)
    if not isinstance(delay, (int, float)) or isinstance(delay, bool) or delay < 0:
        problems.append(f"{where}.delay_ms: expected a number >= 0, got {delay!r}")
    if "exception" in fault and not isinstance(fault["exception"], str):
        problems.append(f"{where}.exception: expected a dotted class path such as \"redis.exceptions.ConnectionError\"")
    return problems


def _suggest(word: str, choices: Iterable[str]) -> str:
    close = difflib.get_close_matches(word, [c for c in choices if not c.startswith("_")], n=1)
    return f" (did you mean {close[0]!r}?)" if close else ""
