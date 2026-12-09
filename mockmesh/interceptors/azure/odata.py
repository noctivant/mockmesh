"""A small evaluator for the OData ``$filter`` expressions Azure Table storage accepts.

Supports comparisons (``eq ne gt ge lt le``), ``and`` / ``or`` / ``not``,
parentheses and the typed literals the Azure SDK sends: ``'text'`` (``''``
escapes a quote), integers and doubles, ``123L`` (Int64), ``true``/``false``,
``datetime'2024-01-01T00:00:00Z'`` and ``guid'…'``. Stored values carrying an
``<name>@odata.type`` annotation (Int64 and DateTime are sent as strings) are
converted before comparing.
"""
from __future__ import annotations

import datetime
import operator
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

Predicate = Callable[[Dict[str, Any]], bool]

_COMPARE = {"eq": operator.eq, "ne": operator.ne, "gt": operator.gt,
            "ge": operator.ge, "lt": operator.lt, "le": operator.le}

_TOKEN = re.compile(r"""
    \s*(?:
      (?P<open>\() | (?P<close>\)) |
      (?P<typed>(?:datetime|guid|X|binary)'(?:[^']|'')*') |
      (?P<string>'(?:[^']|'')*') |
      (?P<number>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?[LlDdMm]?) |
      (?P<word>[A-Za-z_][\w.@]*)
    )""", re.VERBOSE)


class FilterError(ValueError):
    pass


def compile_filter(text: Optional[str]) -> Predicate:
    """``entity -> bool`` for an OData filter (an empty filter matches everything)."""
    if not text or not text.strip():
        return lambda entity: True
    tokens = _tokenize(text)
    parser = _Parser(tokens)
    predicate = parser.expression()
    if parser.pos != len(tokens):
        raise FilterError(f"Unexpected {tokens[parser.pos][1]!r} in filter {text!r}")
    return predicate


def _tokenize(text: str) -> List[Tuple[str, str]]:
    tokens, pos = [], 0
    text = text.rstrip()
    while pos < len(text):
        match = _TOKEN.match(text, pos)
        if not match or match.end() == pos:
            raise FilterError(f"Cannot parse filter at {text[pos:]!r}")
        kind = match.lastgroup or ""
        tokens.append((kind, match.group(kind)))
        pos = match.end()
    return tokens


class _Parser:
    def __init__(self, tokens: List[Tuple[str, str]]) -> None:
        self.tokens = tokens
        self.pos = 0

    def _peek_word(self) -> str:
        if self.pos < len(self.tokens) and self.tokens[self.pos][0] == "word":
            return self.tokens[self.pos][1].lower()
        return ""

    def _take(self) -> Tuple[str, str]:
        if self.pos >= len(self.tokens):
            raise FilterError("Filter ends unexpectedly")
        token = self.tokens[self.pos]
        self.pos += 1
        return token

    def expression(self) -> Predicate:
        left = self._and()
        while self._peek_word() == "or":
            self.pos += 1
            right = self._and()
            left = (lambda a, b: lambda e: a(e) or b(e))(left, right)
        return left

    def _and(self) -> Predicate:
        left = self._not()
        while self._peek_word() == "and":
            self.pos += 1
            right = self._not()
            left = (lambda a, b: lambda e: a(e) and b(e))(left, right)
        return left

    def _not(self) -> Predicate:
        if self._peek_word() == "not":
            self.pos += 1
            inner = self._not()
            return lambda e: not inner(e)
        return self._comparison()

    def _comparison(self) -> Predicate:
        if self.pos < len(self.tokens) and self.tokens[self.pos][0] == "open":
            self.pos += 1
            inner = self.expression()
            if self._take()[0] != "close":
                raise FilterError("Missing ')' in filter")
            return inner
        left = self._operand()
        op = self._peek_word()
        if op not in _COMPARE:
            raise FilterError(f"Expected a comparison operator, got {op or 'end of filter'!r}")
        self.pos += 1
        right = self._operand()
        compare = _COMPARE[op]

        def predicate(entity: Dict[str, Any]) -> bool:
            a, b = _coerce(left(entity), right(entity))
            if a is _MISSING or b is _MISSING:
                return op == "ne"
            try:
                return bool(compare(a, b))
            except TypeError:
                return op == "ne"

        return predicate

    def _operand(self) -> Callable[[Dict[str, Any]], Any]:
        kind, text = self._take()
        if kind == "word":
            lowered = text.lower()
            if lowered in ("true", "false"):
                return lambda e, v=lowered == "true": v
            if lowered == "null":
                return lambda e: None
            return lambda e, name=text: _property(e, name)
        value = _literal(kind, text)
        return lambda e: value


_MISSING = object()


def _literal(kind: str, text: str) -> Any:
    if kind == "string":
        return text[1:-1].replace("''", "'")
    if kind == "number":
        if text[-1] in "Ll":
            return int(text[:-1])
        if text[-1] in "DdMm":
            return float(text[:-1])
        return float(text) if any(c in text for c in ".eE") else int(text)
    if kind == "typed":
        prefix, _, rest = text.partition("'")
        raw = rest[:-1].replace("''", "'")
        if prefix == "datetime":
            return _datetime(raw)
        return raw  # guid / binary compare as text
    raise FilterError(f"Unexpected {text!r} in filter")


def _property(entity: Dict[str, Any], name: str) -> Any:
    if name not in entity:
        return _MISSING
    value = entity[name]
    edm = entity.get(f"{name}@odata.type")
    if edm == "Edm.Int64" and isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return value
    if edm == "Edm.DateTime" and isinstance(value, str):
        return _datetime(value)
    if edm == "Edm.Double" and isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return value
    return value


def _datetime(text: str) -> Any:
    raw = text.strip().replace("Z", "+00:00")
    if "." in raw:  # Python < 3.11 accepts at most 6 fractional digits
        head, _, tail = raw.partition(".")
        digits = re.match(r"\d*", tail).group(0)  # type: ignore[union-attr]
        raw = f"{head}.{digits[:6]}{tail[len(digits):]}"
    try:
        value = datetime.datetime.fromisoformat(raw)
    except ValueError:
        return text
    return value if value.tzinfo else value.replace(tzinfo=datetime.timezone.utc)


def _coerce(a: Any, b: Any) -> Tuple[Any, Any]:
    if isinstance(a, datetime.datetime) and isinstance(b, str):
        return a, _datetime(b)
    if isinstance(b, datetime.datetime) and isinstance(a, str):
        return _datetime(a), b
    if isinstance(a, bool) or isinstance(b, bool):
        return a, b
    if isinstance(a, (int, float)) and isinstance(b, str):
        try:
            return a, type(a)(b)
        except ValueError:
            return a, b
    if isinstance(b, (int, float)) and isinstance(a, str):
        try:
            return type(b)(a), b
        except ValueError:
            return a, b
    return a, b
