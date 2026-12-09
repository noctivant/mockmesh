"""MongoDB query, update and aggregation semantics – pure functions over plain documents.

* :func:`matches` – filters with dotted paths and array fields; ``$eq $ne $gt $gte $lt
  $lte $in $nin $exists $regex $all $size $elemMatch $not $type $mod $and $or $nor $expr``.
* :func:`apply_update` – ``$set $unset $inc $mul $min $max $rename $currentDate
  $setOnInsert $push ($each $position $sort $slice) $addToSet $pull $pullAll $pop``
  and the positional ``$``.
* :func:`project`, :func:`sort_documents` (BSON type order).
* :func:`aggregate` – ``$match $project $addFields $set $unset $group $sort $limit $skip
  $unwind $count $lookup $replaceRoot $replaceWith $sortByCount $sample`` and common
  expression operators.
"""
from __future__ import annotations

import copy
import datetime as _dt
import math
import operator
import random
import re
from typing import Any, Callable, Dict, List, Optional

MISSING: Any = type("Missing", (), {"__repr__": lambda self: "MISSING"})()


# -- paths -------------------------------------------------------------------

def get_path(doc: Any, path: str, default: Any = None) -> Any:
    """The value at a dotted path; through an array of sub-documents, the list of their values."""
    value = doc
    for part in path.split("."):
        if isinstance(value, dict):
            value = value.get(part, MISSING)
        elif isinstance(value, list) and part.isdigit():
            value = value[int(part)] if int(part) < len(value) else MISSING
        elif isinstance(value, list):
            value = [v[part] for v in value if isinstance(v, dict) and part in v] or MISSING
        else:
            value = MISSING
        if value is MISSING:
            return default
    return value


def _parent(doc: dict, path: str, create: bool) -> Any:
    *parents, last = path.split(".")
    node: Any = doc
    for part in parents:
        if isinstance(node, list) and part.isdigit():
            node = node[int(part)] if int(part) < len(node) else None
        elif isinstance(node, dict):
            if create and not isinstance(node.get(part), (dict, list)):
                node[part] = {}
            node = node.get(part)
        else:
            node = None
    return node, last


def set_path(doc: dict, path: str, value: Any) -> None:
    node, key = _parent(doc, path, create=True)
    if isinstance(node, list) and key.isdigit():
        node.extend([None] * (int(key) + 1 - len(node)))
        node[int(key)] = value
    elif isinstance(node, dict):
        node[key] = value


def unset_path(doc: dict, path: str) -> None:
    node, key = _parent(doc, path, create=False)
    if isinstance(node, dict):
        node.pop(key, None)


# -- BSON order and types ------------------------------------------------------

def type_name(value: Any) -> str:
    if value is MISSING:
        return "missing"
    for name, kind in (("null", type(None)), ("bool", bool), ("int", int), ("double", float), ("string", str),
                       ("object", dict), ("array", list), ("binData", (bytes, bytearray)),
                       ("date", _dt.datetime)):
        if isinstance(value, kind):
            return name
    return {"ObjectId": "objectId", "Decimal128": "decimal", "Regex": "regex"}.get(type(value).__name__, "unknown")


_RANK = {"missing": 1, "null": 1, "int": 2, "double": 2, "decimal": 2, "string": 3, "object": 4, "array": 5,
         "binData": 6, "objectId": 7, "bool": 8, "date": 9}


def sort_key(value: Any) -> tuple:
    kind = type_name(value)
    rank = _RANK.get(kind, 10)
    if rank == 1:
        return rank, 0
    if kind == "decimal":
        return rank, value.to_decimal()
    if kind == "date":
        return rank, value.replace(tzinfo=None) - (value.utcoffset() or _dt.timedelta())
    if rank in (4, 5, 7, 10):
        return rank, repr(value) if rank != 7 else str(value)
    return rank, value


def sort_documents(docs: List[dict], spec: Any, direction: Optional[int] = None) -> List[dict]:
    """``spec``: ``"field"`` (+ ``direction``), ``[("a", 1), ("b", -1)]`` or ``{"a": 1, "b": -1}``."""
    keys = [(spec, direction or 1)] if isinstance(spec, str) else list(spec.items() if isinstance(spec, dict) else spec)
    out = list(docs)
    for field, order in reversed(keys):
        def key(doc: dict, f: str = field, low: bool = int(order) == 1) -> tuple:
            value = get_path(doc, f, MISSING)
            if isinstance(value, list) and value:  # arrays sort by their smallest / largest element
                value = (min if low else max)(value, key=sort_key)
            return sort_key(value)
        out.sort(key=key, reverse=int(order) == -1)
    return out


# -- queries ---------------------------------------------------------------------

def _regex(pattern: Any, options: str = "") -> "re.Pattern[str]":
    if isinstance(pattern, re.Pattern):
        return pattern
    if type(pattern).__name__ == "Regex":  # bson.Regex
        return pattern.try_compile()
    flags = {"i": re.I, "m": re.M, "s": re.S, "x": re.X}
    return re.compile(str(pattern), sum(flags.get(c, 0) for c in options))


def _each(value: Any) -> List[Any]:
    """A field's value and, for arrays, its elements – a query matches if any of them does."""
    return [value, *value] if isinstance(value, list) else [value]


def _eq(value: Any, operand: Any) -> bool:
    if isinstance(operand, re.Pattern) or type(operand).__name__ == "Regex":
        return any(isinstance(v, str) and _regex(operand).search(v) for v in _each(value))
    return (value is MISSING and operand is None) or any(v == operand for v in _each(value))


def _compare(test: Callable[[Any, Any], bool]) -> Callable[[Any, Any], bool]:
    def check(value: Any, operand: Any) -> bool:
        b = sort_key(operand)
        return any(a[0] == b[0] and test(a[1], b[1]) for a in map(sort_key, _each(value)))
    return check


def _is_operators(spec: Any) -> bool:
    return isinstance(spec, dict) and bool(spec) and all(str(k).startswith("$") for k in spec)


def _element(item: Any, condition: Any) -> bool:
    if isinstance(item, dict) and isinstance(condition, dict) and not _is_operators(condition):
        return matches(item, condition)
    return _condition(item, condition)


def _types(value: Any, wanted: Any) -> bool:
    names = set(wanted if isinstance(wanted, list) else [wanted])
    if "number" in names:
        names |= {"int", "double", "decimal", "long"}
    return any(type_name(v) in names for v in _each(value))


_QUERY: Dict[str, Callable[[Any, Any], bool]] = {
    "$eq": _eq,
    "$ne": lambda v, o: not _eq(v, o),
    "$gt": _compare(operator.gt), "$gte": _compare(operator.ge),
    "$lt": _compare(operator.lt), "$lte": _compare(operator.le),
    "$in": lambda v, o: any(_eq(v, x) for x in o),
    "$nin": lambda v, o: not any(_eq(v, x) for x in o),
    "$exists": lambda v, o: (v is not MISSING) == bool(o),
    "$all": lambda v, o: isinstance(v, list) and all(_eq(v, x) for x in o),
    "$size": lambda v, o: isinstance(v, list) and len(v) == o,
    "$elemMatch": lambda v, o: isinstance(v, list) and any(_element(i, o) for i in v),
    "$not": lambda v, o: not _condition(v, o),
    "$type": _types,
    "$mod": lambda v, o: any(type_name(x) in ("int", "double") and x % o[0] == o[1] for x in _each(v)),
}


def _condition(value: Any, condition: Any) -> bool:
    if isinstance(condition, re.Pattern) or type(condition).__name__ == "Regex":
        condition = {"$regex": condition}
    if not _is_operators(condition):
        return _eq(value, condition)
    for op, operand in condition.items():
        if op == "$regex":
            ok = _eq(value, _regex(operand, condition.get("$options", "")))
        elif op in _QUERY:
            ok = _QUERY[op](value, operand)
        elif op in ("$options", "$comment"):
            continue
        else:
            raise ValueError(f"MockMesh does not emulate the query operator {op}")
        if not ok:
            return False
    return True


def matches(doc: dict, query: Optional[dict]) -> bool:
    """Whether ``doc`` matches the filter ``query``."""
    for key, condition in (query or {}).items():
        if key in ("$and", "$or", "$nor"):
            hits = [matches(doc, sub) for sub in condition]
            ok = all(hits) if key == "$and" else any(hits) if key == "$or" else not any(hits)
        elif key == "$expr":
            ok = _truthy(evaluate(doc, condition))
        elif key == "$comment":
            ok = True
        else:
            ok = _condition(get_path(doc, key, MISSING), condition)
        if not ok:
            return False
    return True


# -- updates -----------------------------------------------------------------------

def is_update(update: Any) -> bool:
    return _is_operators(update)


def _array(current: Any) -> list:
    if current is MISSING:
        return []
    if not isinstance(current, list):
        raise ValueError("Cannot apply an array operator to a non-array field")
    return list(current)


def _items(arg: Any) -> list:
    return copy.deepcopy(arg["$each"] if isinstance(arg, dict) and "$each" in arg else [arg])


def _push(current: Any, arg: Any) -> list:
    out, mods = _array(current), arg if isinstance(arg, dict) and "$each" in arg else {}
    at = mods.get("$position", len(out))
    out[at:at] = _items(arg)
    if "$sort" in mods:
        spec = mods["$sort"]
        out = sorted(out, key=sort_key, reverse=spec == -1) if isinstance(spec, int) else sort_documents(out, spec)
    if "$slice" in mods:
        out = out[:mods["$slice"]] if mods["$slice"] >= 0 else out[mods["$slice"]:]
    return out


def _add_to_set(current: Any, arg: Any) -> list:
    out = _array(current)
    for item in _items(arg):
        if item not in out:
            out.append(item)
    return out


_UPDATES: Dict[str, Callable[[Any, Any], Any]] = {
    "$set": lambda cur, arg: copy.deepcopy(arg),
    "$setOnInsert": lambda cur, arg: copy.deepcopy(arg),
    "$unset": lambda cur, arg: MISSING,
    "$inc": lambda cur, arg: (0 if cur is MISSING else cur) + arg,
    "$mul": lambda cur, arg: (0 if cur is MISSING else cur) * arg,
    "$min": lambda cur, arg: arg if cur is MISSING or sort_key(arg) < sort_key(cur) else cur,
    "$max": lambda cur, arg: arg if cur is MISSING or sort_key(arg) > sort_key(cur) else cur,
    "$currentDate": lambda cur, arg: _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None, microsecond=0),
    "$push": _push,
    "$addToSet": _add_to_set,
    "$pull": lambda cur, arg: [x for x in _array(cur) if not _element(x, arg)],
    "$pullAll": lambda cur, arg: [x for x in _array(cur) if x not in arg],
    "$pop": lambda cur, arg: _array(cur)[1:] if arg == -1 else _array(cur)[:-1],
}


def _positional(path: str, doc: dict, query: Optional[dict]) -> str:
    """``items.$.qty`` → ``items.<index of the first element the query matched>.qty``."""
    if ".$" not in path or ".$[" in path:
        return path
    prefix, _, rest = path.partition(".$")
    inner = {k[len(prefix) + 1:]: v for k, v in (query or {}).items() if k.startswith(prefix + ".")}
    whole = (query or {}).get(prefix, MISSING)
    if isinstance(whole, dict) and "$elemMatch" in whole:
        whole = whole["$elemMatch"]
    for index, item in enumerate(get_path(doc, prefix, [])):
        if (matches(item, inner) if isinstance(item, dict) else not inner) and \
                (whole is MISSING or _element(item, whole)):
            return f"{prefix}.{index}{rest}"
    raise ValueError("The positional operator did not find the match needed from the query.")


def apply_update(doc: dict, update: dict, *, query: Optional[dict] = None, inserting: bool = False) -> None:
    """Apply an update document (``$`` operators) to ``doc`` in place."""
    if not is_update(update):
        raise ValueError("update only works with $ operators")
    for op, fields in update.items():
        if op not in _UPDATES and op != "$rename":
            raise ValueError(f"MockMesh does not emulate the update operator {op}")
        if op == "$setOnInsert" and not inserting:
            continue
        for path, arg in fields.items():
            path = _positional(path, doc, query)
            current = get_path(doc, path, MISSING)
            if op == "$rename":
                if current is not MISSING:
                    unset_path(doc, path)
                    set_path(doc, arg, current)
            elif not (op in ("$pull", "$pullAll", "$pop") and current is MISSING):
                value = _UPDATES[op](current, arg)
                if value is MISSING:
                    unset_path(doc, path)
                else:
                    set_path(doc, path, value)


def upsert_seed(query: Optional[dict]) -> dict:
    """The document an upsert starts from: the filter's equality conditions."""
    seed: dict = {}
    for key, condition in (query or {}).items():
        if not key.startswith("$") and not _is_operators(condition):
            set_path(seed, key, copy.deepcopy(condition))
        elif isinstance(condition, dict) and "$eq" in condition:
            set_path(seed, key, copy.deepcopy(condition["$eq"]))
    return seed


# -- projection --------------------------------------------------------------------

def project(doc: dict, spec: Any) -> dict:
    """Inclusion (``{"a": 1}``, expressions), exclusion (``{"a": 0}``) or a list of field names."""
    if not spec:
        return doc
    if isinstance(spec, (list, tuple)):
        spec = dict.fromkeys(spec, 1)
    fields = {k: v for k, v in spec.items() if k != "_id"}
    if all(v in (0, False) for v in fields.values()):
        out = copy.deepcopy(doc)
        for path in fields:
            unset_path(out, path)
    else:
        out = {"_id": doc["_id"]} if "_id" in doc else {}
        for path, flag in fields.items():
            value = get_path(doc, path, MISSING) if flag in (1, True) else evaluate(doc, flag)
            if value is not MISSING:
                set_path(out, path, copy.deepcopy(value))
    if spec.get("_id", 1) in (0, False):
        out.pop("_id", None)
    return out


# -- aggregation expressions ---------------------------------------------------------

def _truthy(value: Any) -> bool:
    return value is not MISSING and value is not None and value is not False and not (
        type_name(value) in ("int", "double") and value == 0)


def _numbers(values: List[Any]) -> List[Any]:
    return [v for v in values if type_name(v) in ("int", "double", "decimal")]


_ACCUMULATORS: Dict[str, Callable[[List[Any]], Any]] = {
    "$sum": lambda vs: sum(_numbers(vs)),
    "$avg": lambda vs: sum(_numbers(vs)) / len(_numbers(vs)) if _numbers(vs) else None,
    "$min": lambda vs: min((v for v in vs if v is not None), key=sort_key, default=None),
    "$max": lambda vs: max((v for v in vs if v is not None), key=sort_key, default=None),
    "$first": lambda vs: vs[0] if vs else None,
    "$last": lambda vs: vs[-1] if vs else None,
    "$push": list,
    "$addToSet": lambda vs: [v for i, v in enumerate(vs) if v not in vs[:i]],
}


def _over_array(fn: Callable[[List[Any]], Any]) -> Callable[..., Any]:
    return lambda *a: fn(a[0] if len(a) == 1 and isinstance(a[0], list) else list(a))


def _add(*args: Any) -> Any:
    dates = [a for a in args if isinstance(a, _dt.datetime)]
    total = sum(a for a in args if not isinstance(a, _dt.datetime))
    return dates[0] + _dt.timedelta(milliseconds=total) if dates else total


def _subtract(a: Any, b: Any) -> Any:
    result = a - b
    return result // _dt.timedelta(milliseconds=1) if isinstance(result, _dt.timedelta) else result


def _cmp(test: Callable[[Any, Any], bool]) -> Callable[[Any, Any], bool]:
    return lambda a, b: test(sort_key(a), sort_key(b))


_EXPRESSIONS: Dict[str, Callable[..., Any]] = {
    "$add": _add, "$subtract": _subtract, "$multiply": lambda *a: math.prod(a),
    "$divide": operator.truediv, "$mod": operator.mod, "$pow": operator.pow,
    "$abs": abs, "$ceil": math.ceil, "$floor": math.floor, "$round": lambda v, places=0: round(v, places),
    "$concat": lambda *a: "".join(a), "$split": lambda s, sep: s.split(sep),
    "$toUpper": lambda v: "" if v is None else str(v).upper(),
    "$toLower": lambda v: "" if v is None else str(v).lower(),
    "$trim": lambda v: "" if v is None else str(v).strip(),
    "$substr": lambda s, i, n: s[i:i + n], "$substrCP": lambda s, i, n: s[i:i + n], "$strLenCP": len,
    "$toString": str, "$toInt": lambda v: int(float(v)), "$toDouble": float, "$size": len,
    "$ifNull": lambda *a: next((v for v in a if v is not None), None),
    "$eq": _cmp(operator.eq), "$ne": _cmp(operator.ne), "$gt": _cmp(operator.gt), "$gte": _cmp(operator.ge),
    "$lt": _cmp(operator.lt), "$lte": _cmp(operator.le),
    "$cmp": lambda a, b: (sort_key(a) > sort_key(b)) - (sort_key(a) < sort_key(b)),
    "$and": lambda *a: all(map(_truthy, a)), "$or": lambda *a: any(map(_truthy, a)),
    "$not": lambda v: not _truthy(v),
    "$in": lambda v, array: any(_eq(v, x) for x in array),
    "$arrayElemAt": lambda array, i: array[i] if -len(array) <= i < len(array) else None,
    "$concatArrays": lambda *a: [x for array in a for x in array],
    "$mergeObjects": _over_array(lambda ds: {k: v for d in ds if isinstance(d, dict) for k, v in d.items()}),
    "$year": lambda d: d.year, "$month": lambda d: d.month, "$dayOfMonth": lambda d: d.day,
    "$hour": lambda d: d.hour, "$minute": lambda d: d.minute, "$second": lambda d: d.second,
    "$dayOfWeek": lambda d: d.isoweekday() % 7 + 1,
    "$type": type_name,
    **{op: _over_array(fn) for op, fn in _ACCUMULATORS.items()},
}
#: Operators that give null when an argument is null or missing.
_NULL_PROPAGATING = frozenset({"$add", "$subtract", "$multiply", "$divide", "$mod", "$pow", "$abs", "$ceil",
                               "$floor", "$round", "$concat", "$split", "$substr", "$substrCP", "$toString",
                               "$toInt", "$toDouble", "$arrayElemAt", "$concatArrays", "$year", "$month",
                               "$dayOfMonth", "$hour", "$minute", "$second", "$dayOfWeek"})


def evaluate(doc: Any, expr: Any, scope: Optional[Dict[str, Any]] = None) -> Any:
    """An aggregation expression (``"$field"``, ``"$$var"``, ``{"$op": …}``, literals) against ``doc``."""
    scope = scope or {}
    if isinstance(expr, str) and expr.startswith("$$"):
        name, _, rest = expr[2:].partition(".")
        base = doc if name in ("ROOT", "CURRENT") else scope.get(name)
        return get_path(base, rest) if rest else base
    if isinstance(expr, str) and expr.startswith("$"):
        return get_path(doc, expr[1:])
    if isinstance(expr, list):
        return [evaluate(doc, e, scope) for e in expr]
    if not isinstance(expr, dict):
        return expr
    if len(expr) != 1 or not next(iter(expr)).startswith("$"):
        return {k: evaluate(doc, v, scope) for k, v in expr.items()}
    op, arg = next(iter(expr.items()))
    if op == "$literal":
        return arg
    if op == "$cond":
        test, then, other = (arg["if"], arg["then"], arg["else"]) if isinstance(arg, dict) else arg
        return evaluate(doc, then if _truthy(evaluate(doc, test, scope)) else other, scope)
    if op == "$switch":
        branch = next((b for b in arg["branches"] if _truthy(evaluate(doc, b["case"], scope))), None)
        return evaluate(doc, branch["then"] if branch else arg.get("default"), scope)
    if op in ("$filter", "$map"):
        name, items = arg.get("as", "this"), evaluate(doc, arg["input"], scope) or []
        if op == "$filter":
            return [i for i in items if _truthy(evaluate(doc, arg["cond"], {**scope, name: i}))]
        return [evaluate(doc, arg["in"], {**scope, name: i}) for i in items]
    if op == "$dateToString":
        value = evaluate(doc, arg["date"], scope)
        fmt = arg.get("format", "%Y-%m-%dT%H:%M:%S.%LZ")
        return None if value is None else value.strftime(fmt.replace("%L", f"{value.microsecond // 1000:03d}"))
    if op not in _EXPRESSIONS:
        raise ValueError(f"MockMesh does not emulate the aggregation operator {op}")
    if isinstance(arg, dict) and "date" in arg:
        arg = arg["date"]
    args = evaluate(doc, arg, scope) if isinstance(arg, list) else [evaluate(doc, arg, scope)]
    if op in _NULL_PROPAGATING and any(a is None for a in args):
        return None
    return _EXPRESSIONS[op](*args)


# -- aggregation pipeline --------------------------------------------------------------

def _group(docs: List[dict], spec: dict) -> List[dict]:
    groups: Dict[str, tuple] = {}
    for doc in docs:
        key = evaluate(doc, spec["_id"])
        groups.setdefault(repr(key), (key, []))[1].append(doc)
    rows = []
    for key, members in groups.values():
        row = {"_id": key}
        for field, accumulator in spec.items():
            if field != "_id":
                (op, expr), = accumulator.items()
                if op == "$count":
                    op, expr = "$sum", 1
                if op not in _ACCUMULATORS:
                    raise ValueError(f"MockMesh does not emulate the $group accumulator {op}")
                row[field] = _ACCUMULATORS[op]([evaluate(d, expr) for d in members])
        rows.append(row)
    return rows


def _unwind(docs: List[dict], spec: Any) -> List[dict]:
    spec = {"path": spec} if isinstance(spec, str) else spec
    path, index = spec["path"][1:], spec.get("includeArrayIndex")
    out = []
    for doc in docs:
        value = get_path(doc, path, MISSING)
        if value is MISSING or value is None or value == []:
            if spec.get("preserveNullAndEmptyArrays"):
                out.append({**doc, **({index: None} if index else {})})
            continue
        for i, item in enumerate(value) if isinstance(value, list) else [(None, value)]:
            row = copy.deepcopy(doc)
            set_path(row, path, item)
            if index:
                row[index] = i
            out.append(row)
    return out


def _add_fields(docs: List[dict], spec: dict) -> List[dict]:
    for doc in docs:
        for path, value in [(p, evaluate(doc, e)) for p, e in spec.items()]:
            set_path(doc, path, value)
    return docs


_STAGES: Dict[str, Callable[[List[dict], Any], List[dict]]] = {
    "$match": lambda docs, s: [d for d in docs if matches(d, s)],
    "$project": lambda docs, s: [project(d, s) for d in docs],
    "$addFields": _add_fields, "$set": _add_fields,
    "$unset": lambda docs, s: [project(d, dict.fromkeys([s] if isinstance(s, str) else s, 0)) for d in docs],
    "$group": _group,
    "$sort": sort_documents,
    "$limit": lambda docs, n: docs[:n],
    "$skip": lambda docs, n: docs[n:],
    "$unwind": _unwind,
    "$count": lambda docs, name: [{name: len(docs)}] if docs else [],
    "$replaceRoot": lambda docs, s: [evaluate(d, s["newRoot"]) for d in docs],
    "$replaceWith": lambda docs, s: [evaluate(d, s) for d in docs],
    "$sortByCount": lambda docs, s: sort_documents(_group(docs, {"_id": s, "count": {"$sum": 1}}), {"count": -1}),
    "$sample": lambda docs, s: random.sample(docs, min(s["size"], len(docs))),
}


def aggregate(docs: List[dict], pipeline: List[dict],
              collection: Optional[Callable[[str], List[dict]]] = None) -> List[dict]:
    """Run ``pipeline`` over ``docs``; ``collection(name)`` gives another collection's documents (``$lookup``)."""
    docs = copy.deepcopy(list(docs))
    for stage in pipeline:
        (name, spec), = stage.items()
        if name == "$lookup" and collection is not None:
            for doc in docs:
                joined = collection(spec["from"])
                if "localField" in spec:
                    local = get_path(doc, spec["localField"])
                    wanted = local if isinstance(local, list) else [local]
                    joined = [f for f in joined if _QUERY["$in"](get_path(f, spec["foreignField"], MISSING), wanted)]
                doc[spec["as"]] = aggregate(joined, spec.get("pipeline", []), collection)
        elif name in _STAGES:
            docs = _STAGES[name](docs, spec)
        else:
            raise ValueError(f"MockMesh does not emulate the {name} stage")
    return docs
