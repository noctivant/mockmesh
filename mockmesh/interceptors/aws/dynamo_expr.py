"""A small interpreter for DynamoDB expressions.

Supports condition / filter / key-condition expressions, update expressions
and projection expressions, operating on items in native AttributeValue
form (``{"name": {"S": "x"}, "n": {"N": "1"}}``).
"""
from __future__ import annotations

import copy
import re
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

AV = Dict[str, Any]
Item = Dict[str, AV]
PathPart = Union[str, int]


class ExpressionError(ValueError):
    """Raised for expressions MockMesh cannot parse (maps to ValidationException)."""


# ---------------------------------------------------------------------------
# Tokenizer
# ---------------------------------------------------------------------------

_TOKEN_RE = re.compile(r"""
    \s*(?:
      (?P<num>\d+)
    | (?P<op><>|<=|>=|=|<|>|\(|\)|\[|\]|,|\.|\+|-)
    | (?P<placeholder>[:#][A-Za-z0-9_]+)
    | (?P<name>[A-Za-z_][A-Za-z0-9_]*)
    )""", re.VERBOSE)

_KEYWORDS = {"AND", "OR", "NOT", "BETWEEN", "IN", "SET", "REMOVE", "ADD", "DELETE"}


def _tokenize(expr: str) -> List[Tuple[str, str]]:
    tokens: List[Tuple[str, str]] = []
    pos = 0
    expr = expr.strip()
    while pos < len(expr):
        m = _TOKEN_RE.match(expr, pos)
        if not m or m.end() == pos:
            raise ExpressionError(f"Invalid expression near: {expr[pos:pos + 20]!r}")
        pos = m.end()
        kind = m.lastgroup or ""
        text = m.group(kind)
        if kind == "name" and text.upper() in _KEYWORDS:
            tokens.append(("kw", text.upper()))
        else:
            tokens.append((kind, text))
    return tokens


class _Parser:
    def __init__(self, expr: str, names: Optional[Dict[str, str]], values: Optional[Dict[str, AV]]) -> None:
        self.tokens = _tokenize(expr)
        self.i = 0
        self.names = names or {}
        self.values = values or {}

    # -- token helpers ---------------------------------------------------

    def peek(self, offset: int = 0) -> Tuple[str, str]:
        j = self.i + offset
        return self.tokens[j] if j < len(self.tokens) else ("eof", "")

    def take(self) -> Tuple[str, str]:
        tok = self.peek()
        self.i += 1
        return tok

    def accept(self, text: str) -> bool:
        kind, val = self.peek()
        if kind in ("op", "kw") and val == text:
            self.i += 1
            return True
        return False

    def expect(self, text: str) -> None:
        if not self.accept(text):
            raise ExpressionError(f"Expected {text!r}, found {self.peek()[1]!r}")

    def at_end(self) -> bool:
        return self.i >= len(self.tokens)

    # -- operands --------------------------------------------------------

    def path(self) -> List[PathPart]:
        parts: List[PathPart] = [self._name()]
        while True:
            if self.accept("."):
                parts.append(self._name())
            elif self.accept("["):
                kind, val = self.take()
                if kind != "num":
                    raise ExpressionError("List index must be a number")
                parts.append(int(val))
                self.expect("]")
            else:
                return parts

    def _name(self) -> str:
        kind, val = self.take()
        if kind == "placeholder" and val.startswith("#"):
            if val not in self.names:
                raise ExpressionError(f"Undefined ExpressionAttributeName {val}")
            return self.names[val]
        if kind == "name":
            return val
        raise ExpressionError(f"Expected attribute name, found {val!r}")

    def value_ref(self) -> AV:
        kind, val = self.take()
        if kind != "placeholder" or not val.startswith(":"):
            raise ExpressionError(f"Expected value placeholder, found {val!r}")
        if val not in self.values:
            raise ExpressionError(f"Undefined ExpressionAttributeValue {val}")
        return self.values[val]


# ---------------------------------------------------------------------------
# AttributeValue helpers
# ---------------------------------------------------------------------------

def av_type(av: Any) -> Optional[str]:
    if isinstance(av, dict) and len(av) == 1:
        return next(iter(av))
    return None


def _num(av: AV) -> Decimal:
    try:
        return Decimal(str(av["N"]))
    except (KeyError, InvalidOperation) as exc:
        raise ExpressionError(f"Not a number: {av}") from exc


def _fmt_num(d: Decimal) -> str:
    if d == d.to_integral_value():
        return str(d.quantize(Decimal(1)))
    return format(d.normalize(), "f")


def av_equal(a: Optional[AV], b: Optional[AV]) -> bool:
    if a is None or b is None:
        return False
    ta, tb = av_type(a), av_type(b)
    if ta != tb:
        return False
    if ta == "N":
        return _num(a) == _num(b)
    if ta in ("SS", "BS"):
        return set(a[ta]) == set(b[tb])
    if ta == "NS":
        return {Decimal(x) for x in a[ta]} == {Decimal(x) for x in b[tb]}
    return a == b


def _compare(a: Optional[AV], b: Optional[AV]) -> Optional[int]:
    if a is None or b is None:
        return None
    ta, tb = av_type(a), av_type(b)
    if ta != tb or ta not in ("N", "S", "B"):
        return None
    x, y = (_num(a), _num(b)) if ta == "N" else (a[ta], b[tb])
    return (x > y) - (x < y)


def get_path(item: Item, path: Sequence[PathPart]) -> Optional[AV]:
    cur: Any = {"M": item}
    for part in path:
        t = av_type(cur)
        if isinstance(part, int):
            if t != "L" or part >= len(cur["L"]):
                return None
            cur = cur["L"][part]
        else:
            if t != "M" or part not in cur["M"]:
                return None
            cur = cur["M"][part]
    return cur


def _set_path(item: Item, path: Sequence[PathPart], value: AV) -> None:
    container: Any = item
    for idx, part in enumerate(path[:-1]):
        nxt = container[part] if isinstance(part, int) else container.get(part)
        t = av_type(nxt)
        if t == "M":
            container = nxt["M"]
        elif t == "L":
            container = nxt["L"]
        else:
            raise ExpressionError(f"Path {'.'.join(map(str, path[:idx + 1]))} is not a map or list")
    last = path[-1]
    if isinstance(last, int):
        if last < len(container):
            container[last] = value
        else:
            container.append(value)
    else:
        container[last] = value


def _remove_path(item: Item, path: Sequence[PathPart]) -> None:
    parent = get_path(item, path[:-1]) if len(path) > 1 else {"M": item}
    last = path[-1]
    t = av_type(parent)
    if t == "M" and isinstance(last, str):
        parent["M"].pop(last, None)
    elif t == "L" and isinstance(last, int) and last < len(parent["L"]):
        parent["L"].pop(last)


def _size(av: Optional[AV]) -> Optional[AV]:
    t = av_type(av)
    if t is None:
        return None
    v = av[t]  # type: ignore[index]
    if t in ("S", "B"):
        return {"N": str(len(v))}
    if t in ("SS", "NS", "BS", "L", "M"):
        return {"N": str(len(v))}
    return None


# ---------------------------------------------------------------------------
# Condition expressions
# ---------------------------------------------------------------------------

class _ConditionParser(_Parser):

    def parse(self, item: Item) -> bool:
        self.item = item
        result = self.or_expr()
        if not self.at_end():
            raise ExpressionError(f"Unexpected token {self.peek()[1]!r}")
        return result

    def or_expr(self) -> bool:
        result = self.and_expr()
        while self.accept("OR"):
            rhs = self.and_expr()
            result = result or rhs
        return result

    def and_expr(self) -> bool:
        result = self.not_expr()
        while self.accept("AND"):
            rhs = self.not_expr()
            result = result and rhs
        return result

    def not_expr(self) -> bool:
        if self.accept("NOT"):
            return not self.not_expr()
        return self.predicate()

    def predicate(self) -> bool:
        kind, val = self.peek()
        if kind == "op" and val == "(":
            # Could be a parenthesised condition.
            save = self.i
            self.take()
            try:
                result = self.or_expr()
                self.expect(")")
                return result
            except ExpressionError:
                self.i = save
        if kind == "name" and self.peek(1) == ("op", "(") and val != "size":
            return self.function(val)

        lhs = self.operand()
        if self.accept("BETWEEN"):
            lo = self.operand()
            self.expect("AND")
            hi = self.operand()
            c1, c2 = _compare(lhs, lo), _compare(lhs, hi)
            return c1 is not None and c2 is not None and c1 >= 0 and c2 <= 0
        if self.accept("IN"):
            self.expect("(")
            options = [self.operand()]
            while self.accept(","):
                options.append(self.operand())
            self.expect(")")
            return any(av_equal(lhs, o) for o in options)
        kind, op = self.take()
        if kind != "op" or op not in ("=", "<>", "<", "<=", ">", ">="):
            raise ExpressionError(f"Expected comparator, found {op!r}")
        rhs = self.operand()
        if op == "=":
            return av_equal(lhs, rhs)
        if op == "<>":
            return lhs is not None and rhs is not None and not av_equal(lhs, rhs)
        c = _compare(lhs, rhs)
        if c is None:
            return False
        return {"<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0}[op]

    def operand(self) -> Optional[AV]:
        kind, val = self.peek()
        if kind == "placeholder" and val.startswith(":"):
            return self.value_ref()
        if kind == "name" and val == "size" and self.peek(1) == ("op", "("):
            self.take()
            self.expect("(")
            p = self.path()
            self.expect(")")
            return _size(get_path(self.item, p))
        return get_path(self.item, self.path())

    def function(self, fname: str) -> bool:
        self.take()
        self.expect("(")
        p = self.path()
        args: List[Optional[AV]] = []
        while self.accept(","):
            args.append(self.operand())
        self.expect(")")
        target = get_path(self.item, p)
        if fname == "attribute_exists":
            return target is not None
        if fname == "attribute_not_exists":
            return target is None
        if fname == "attribute_type":
            return target is not None and bool(args) and av_type(target) == (args[0] or {}).get("S")
        if fname == "begins_with":
            t = av_type(target)
            arg = args[0] if args else None
            return t in ("S", "B") and av_type(arg) == t and str(target[t]).startswith(str(arg[t]))  # type: ignore[index]
        if fname == "contains":
            t = av_type(target)
            arg = args[0] if args else None
            if target is None or arg is None:
                return False
            at = av_type(arg)
            if t == "S" and at == "S":
                return arg["S"] in target["S"]
            if t in ("SS", "NS", "BS") and at == t[0]:
                return any(av_equal({at: x}, arg) for x in target[t])
            if t == "L":
                return any(av_equal(x, arg) for x in target["L"])
            return False
        raise ExpressionError(f"Unsupported function {fname}")


def evaluate_condition(
    expression: Optional[str],
    item: Optional[Item],
    names: Optional[Dict[str, str]] = None,
    values: Optional[Dict[str, AV]] = None,
) -> bool:
    """True if ``item`` satisfies ``expression`` (an empty expression always matches)."""
    if not expression or not expression.strip():
        return True
    return _ConditionParser(expression, names, values).parse(item or {})


# ---------------------------------------------------------------------------
# Update expressions
# ---------------------------------------------------------------------------

class _UpdateParser(_Parser):

    def apply(self, item: Item) -> Item:
        self.item = copy.deepcopy(item)
        self.source = item  # values on the RHS are read from the pre-update item
        while not self.at_end():
            kind, clause = self.take()
            if kind != "kw" or clause not in ("SET", "REMOVE", "ADD", "DELETE"):
                raise ExpressionError(f"Expected SET/REMOVE/ADD/DELETE, found {clause!r}")
            while True:
                getattr(self, f"_{clause.lower()}")()
                if not self.accept(","):
                    break
        return self.item

    def _set(self) -> None:
        p = self.path()
        self.expect("=")
        value = self._set_value()
        _set_path(self.item, p, value)

    def _set_value(self) -> AV:
        left = self._set_operand()
        if self.accept("+"):
            right = self._set_operand()
            return {"N": _fmt_num(_num(left) + _num(right))}
        if self.accept("-"):
            right = self._set_operand()
            return {"N": _fmt_num(_num(left) - _num(right))}
        return left

    def _set_operand(self) -> AV:
        kind, val = self.peek()
        if kind == "placeholder" and val.startswith(":"):
            return copy.deepcopy(self.value_ref())
        if kind == "name" and self.peek(1) == ("op", "("):
            fname = val
            self.take()
            self.expect("(")
            if fname == "if_not_exists":
                p = self.path()
                self.expect(",")
                default = self._set_operand()
                self.expect(")")
                existing = get_path(self.source, p)
                return copy.deepcopy(existing) if existing is not None else default
            if fname == "list_append":
                a = self._set_operand()
                self.expect(",")
                b = self._set_operand()
                self.expect(")")
                return {"L": list(a.get("L", [])) + list(b.get("L", []))}
            raise ExpressionError(f"Unsupported function {fname}")
        p = self.path()
        existing = get_path(self.source, p)
        if existing is None:
            raise ExpressionError(f"The provided expression refers to an attribute that does not exist: {p}")
        return copy.deepcopy(existing)

    def _remove(self) -> None:
        _remove_path(self.item, self.path())

    def _add(self) -> None:
        p = self.path()
        value = self.value_ref()
        current = get_path(self.item, p)
        t = av_type(value)
        if t == "N":
            base = _num(current) if current is not None else Decimal(0)
            _set_path(self.item, p, {"N": _fmt_num(base + _num(value))})
        elif t in ("SS", "NS", "BS"):
            existing = list(current[t]) if current is not None and av_type(current) == t else []
            _set_path(self.item, p, {t: existing + [x for x in value[t] if x not in existing]})
        else:
            raise ExpressionError("ADD supports only numbers and sets")

    def _delete(self) -> None:
        p = self.path()
        value = self.value_ref()
        current = get_path(self.item, p)
        t = av_type(value)
        if current is None or av_type(current) != t:
            return
        remaining = [x for x in current[t] if x not in value[t]]
        if remaining:
            _set_path(self.item, p, {t: remaining})
        else:
            _remove_path(self.item, p)


def apply_update(
    item: Item,
    expression: Optional[str],
    names: Optional[Dict[str, str]] = None,
    values: Optional[Dict[str, AV]] = None,
) -> Item:
    if not expression or not expression.strip():
        return copy.deepcopy(item)
    return _UpdateParser(expression, names, values).apply(item)


def apply_attribute_updates(item: Item, updates: Dict[str, Any]) -> Item:
    """Legacy ``AttributeUpdates`` parameter."""
    result = copy.deepcopy(item)
    for name, spec in (updates or {}).items():
        action = (spec or {}).get("Action", "PUT")
        value = (spec or {}).get("Value")
        if action == "DELETE" and value is None:
            result.pop(name, None)
        elif action == "PUT" and value is not None:
            result[name] = value
        elif action == "ADD" and value is not None:
            names = {"#a": name}
            result = apply_update(result, "ADD #a :v", names, {":v": value})
        elif action == "DELETE":
            result = apply_update(result, "DELETE #a :v", {"#a": name}, {":v": value})
    return result


# ---------------------------------------------------------------------------
# Projection expressions
# ---------------------------------------------------------------------------

def project(item: Item, expression: Optional[str], names: Optional[Dict[str, str]] = None) -> Item:
    if not expression or not expression.strip():
        return item
    parser = _Parser(expression, names, None)
    out: Item = {}
    while not parser.at_end():
        p = parser.path()
        value = get_path(item, p)
        if value is not None:
            # Rebuild nested structure for the projected path.
            if len(p) == 1:
                out[p[0]] = copy.deepcopy(value)  # type: ignore[index]
            else:
                top = p[0]
                out.setdefault(top, copy.deepcopy(item[top]))  # type: ignore[index]
        if not parser.accept(","):
            break
    return out
