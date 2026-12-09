from __future__ import annotations

import json
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from mockmesh.core.logger import get_logger
from mockmesh.interceptors.aws.dynamo_expr import (
    ExpressionError,
    apply_attribute_updates,
    apply_update,
    av_equal,
    evaluate_condition,
    project,
)
from mockmesh.interceptors.aws.protocol import AwsServiceError
from mockmesh.storage.manager import to_attribute_values
from mockmesh.storage.utils import utc_now

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_log = get_logger("interceptors.aws.dynamodb")

Item = Dict[str, Any]


# ---------------------------------------------------------------------------
# Expression helpers (lenient: unsupported syntax is logged and ignored)
# ---------------------------------------------------------------------------

def _matches(expr: Optional[str], item: Optional[Item], p: Dict[str, Any]) -> bool:
    try:
        return evaluate_condition(expr, item, p.get("ExpressionAttributeNames"), p.get("ExpressionAttributeValues"))
    except ExpressionError as exc:
        _log.warning("Unsupported DynamoDB expression – ignored", extra={"mm_expression": expr, "mm_error": str(exc)})
        return True


def _check_condition(p: Dict[str, Any], existing: Optional[Item]) -> None:
    expr = p.get("ConditionExpression")
    if expr and not _matches(expr, existing, p):
        raise AwsServiceError("ConditionalCheckFailedException", "The conditional request failed")
    for name, spec in (p.get("Expected") or {}).items():  # legacy parameter
        current = (existing or {}).get(name)
        if spec.get("Exists") is False and current is not None:
            raise AwsServiceError("ConditionalCheckFailedException", "The conditional request failed")
        if "Value" in spec and not av_equal(current, spec["Value"]):
            raise AwsServiceError("ConditionalCheckFailedException", "The conditional request failed")


def _legacy_key_conditions(conditions: Dict[str, Any]) -> tuple[str, Dict[str, str], Dict[str, Any]]:
    """Translate the legacy ``KeyConditions`` / ``ScanFilter`` parameter to an expression."""
    ops = {"EQ": "=", "LT": "<", "LE": "<=", "GT": ">", "GE": ">=", "NE": "<>"}
    parts, names, values = [], {}, {}
    for i, (attr, cond) in enumerate(conditions.items()):
        names[f"#k{i}"] = attr
        op = cond.get("ComparisonOperator", "EQ")
        vals = cond.get("AttributeValueList", [])
        for j, v in enumerate(vals):
            values[f":k{i}_{j}"] = v
        if op in ops:
            parts.append(f"#k{i} {ops[op]} :k{i}_0")
        elif op == "BETWEEN":
            parts.append(f"#k{i} BETWEEN :k{i}_0 AND :k{i}_1")
        elif op == "BEGINS_WITH":
            parts.append(f"begins_with(#k{i}, :k{i}_0)")
        elif op == "CONTAINS":
            parts.append(f"contains(#k{i}, :k{i}_0)")
        elif op == "NULL":
            parts.append(f"attribute_not_exists(#k{i})")
        elif op == "NOT_NULL":
            parts.append(f"attribute_exists(#k{i})")
    return " AND ".join(parts), names, values


def _with_legacy(p: Dict[str, Any], expr_key: str, legacy_key: str) -> Dict[str, Any]:
    if p.get(expr_key) or not p.get(legacy_key):
        return p
    expr, names, values = _legacy_key_conditions(p[legacy_key])
    return {**p, expr_key: expr,
            "ExpressionAttributeNames": {**(p.get("ExpressionAttributeNames") or {}), **names},
            "ExpressionAttributeValues": {**(p.get("ExpressionAttributeValues") or {}), **values}}


# ---------------------------------------------------------------------------
# Table metadata
# ---------------------------------------------------------------------------

def _table_arn(table: str) -> str:
    return f"arn:aws:dynamodb:us-east-1:123456789012:table/{table}"


def _describe(sm: "StorageManager", table: str) -> Dict[str, Any]:
    meta = sm.dynamo_describe_table(table) or {"TableName": table, "KeySchema": [], "AttributeDefinitions": []}
    items = sm.dynamo_scan(table)
    desc = {
        "TableName": table,
        "TableStatus": "ACTIVE",
        "TableArn": _table_arn(table),
        "TableId": f"mock-{table}",
        "KeySchema": meta.get("KeySchema", []),
        "AttributeDefinitions": meta.get("AttributeDefinitions", []),
        "CreationDateTime": meta.get("CreationDateTime") or utc_now(),
        "ItemCount": len(items),
        "TableSizeBytes": sum(len(json.dumps(i)) for i in items),
        "ProvisionedThroughput": meta.get("ProvisionedThroughput")
        or {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5, "NumberOfDecreasesToday": 0},
    }
    if meta.get("BillingMode"):
        desc["BillingModeSummary"] = {"BillingMode": meta["BillingMode"]}
    for idx_key in ("GlobalSecondaryIndexes", "LocalSecondaryIndexes"):
        if meta.get(idx_key):
            desc[idx_key] = [
                {**idx, "IndexStatus": "ACTIVE", "IndexArn": f"{_table_arn(table)}/index/{idx.get('IndexName')}",
                 "ItemCount": len(items)}
                for idx in meta[idx_key]
            ]
    if meta.get("StreamSpecification"):
        desc["StreamSpecification"] = meta["StreamSpecification"]
    return desc


def _index_key_names(sm: "StorageManager", table: str, index: Optional[str]) -> List[str]:
    if not index:
        return sm.dynamo_key_names(table)
    meta = sm.dynamo_describe_table(table) or {}
    for idx in (meta.get("GlobalSecondaryIndexes") or []) + (meta.get("LocalSecondaryIndexes") or []):
        if idx.get("IndexName") == index:
            schema = sorted(idx.get("KeySchema", []), key=lambda k: k.get("KeyType") != "HASH")
            return [k["AttributeName"] for k in schema]
    return []


def _sort_value(av: Optional[Dict[str, Any]]) -> Any:
    if not av:
        return (0, "")
    t, v = next(iter(av.items()))
    if t == "N":
        return (1, Decimal(str(v)))
    return (2, str(v))


# ---------------------------------------------------------------------------
# Paging / selection
# ---------------------------------------------------------------------------

def _page(sm: "StorageManager", table: str, items: List[Item], p: Dict[str, Any],
          key_names: List[str]) -> Dict[str, Any]:
    start = p.get("ExclusiveStartKey")
    if start:
        for i, item in enumerate(items):
            if all(av_equal(item.get(k), v) for k, v in start.items()):
                items = items[i + 1:]
                break
    scanned = len(items)
    limit = p.get("Limit")
    last_key = None
    if limit and len(items) > int(limit):
        items = items[: int(limit)]
        scanned = len(items)
        table_keys = sm.dynamo_key_names(table) or list(start or {}) or key_names
        last_key = {k: items[-1][k] for k in dict.fromkeys(table_keys + key_names) if k in items[-1]}

    filtered = [i for i in items if _matches(p.get("FilterExpression"), i, p)]
    out: Dict[str, Any] = {"Count": len(filtered), "ScannedCount": scanned}
    if p.get("Select") != "COUNT":
        out["Items"] = [project(i, p.get("ProjectionExpression"), p.get("ExpressionAttributeNames"))
                        for i in filtered]
    if last_key:
        out["LastEvaluatedKey"] = last_key
    return out


def _return_values(mode: Optional[str], old: Optional[Item], new: Optional[Item]) -> Dict[str, Any]:
    mode = (mode or "NONE").upper()
    if mode in ("ALL_OLD", "UPDATED_OLD") and old:
        return {"Attributes": old}
    if mode in ("ALL_NEW", "UPDATED_NEW") and new:
        if mode == "UPDATED_NEW" and old:
            return {"Attributes": {k: v for k, v in new.items() if old.get(k) != v}}
        return {"Attributes": new}
    return {}


# ---------------------------------------------------------------------------
# Item operations shared by single, batch and transactional calls
# ---------------------------------------------------------------------------

def _put(sm: "StorageManager", p: Dict[str, Any]) -> Dict[str, Any]:
    table, item = p["TableName"], p.get("Item") or {}
    _check_condition(p, sm.dynamo_existing(table, item))
    old = sm.dynamo_put(table, item)
    return _return_values(p.get("ReturnValues"), old, None)


def _update(sm: "StorageManager", p: Dict[str, Any]) -> Dict[str, Any]:
    table, key = p["TableName"], to_attribute_values(p.get("Key") or {})
    existing = sm.dynamo_get(table, key)
    _check_condition(p, existing)
    base = dict(existing) if existing else dict(key)
    try:
        if p.get("UpdateExpression"):
            new = apply_update(base, p["UpdateExpression"], p.get("ExpressionAttributeNames"),
                               p.get("ExpressionAttributeValues"))
        else:
            new = apply_attribute_updates(base, p.get("AttributeUpdates") or {})
    except ExpressionError as exc:
        raise AwsServiceError("ValidationException", str(exc)) from exc
    new.update(key)
    sm.dynamo_put(table, new)
    return _return_values(p.get("ReturnValues"), existing, new)


def _delete(sm: "StorageManager", p: Dict[str, Any]) -> Dict[str, Any]:
    table, key = p["TableName"], p.get("Key") or {}
    existing = sm.dynamo_get(table, key)
    _check_condition(p, existing)
    old = sm.dynamo_delete_item(table, key)
    return _return_values(p.get("ReturnValues"), old, None)


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------

def handle_dynamodb(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    from mockmesh.interceptors.aws.protocol import api_params

    p = params if params is not None else api_params(req)
    table = p.get("TableName", "")

    if operation == "CreateTable":
        extra = {k: p[k] for k in ("GlobalSecondaryIndexes", "LocalSecondaryIndexes", "BillingMode",
                                   "ProvisionedThroughput", "StreamSpecification") if p.get(k)}
        sm.dynamo_create_table(table, p.get("KeySchema", []), p.get("AttributeDefinitions", []), **extra)
        return {"TableDescription": _describe(sm, table)}

    if operation == "DescribeTable":
        return {"Table": _describe(sm, table)}

    if operation == "DeleteTable":
        desc = _describe(sm, table)
        sm.dynamo_delete_table(table)
        return {"TableDescription": {**desc, "TableStatus": "DELETING"}}

    if operation == "ListTables":
        names = sm.dynamo_list_tables()
        start = p.get("ExclusiveStartTableName")
        if start:
            names = [n for n in names if n > start]
        limit = int(p.get("Limit") or 100)
        out: Dict[str, Any] = {"TableNames": names[:limit]}
        if len(names) > limit:
            out["LastEvaluatedTableName"] = names[limit - 1]
        return out

    if operation == "PutItem":
        return _put(sm, p)

    if operation == "GetItem":
        item = sm.dynamo_get(table, p.get("Key") or {})
        if item is None:
            return {}
        return {"Item": project(item, p.get("ProjectionExpression"), p.get("ExpressionAttributeNames"))}

    if operation == "DeleteItem":
        return _delete(sm, p)

    if operation == "UpdateItem":
        return _update(sm, p)

    if operation == "Query":
        p = _with_legacy(_with_legacy(p, "KeyConditionExpression", "KeyConditions"), "FilterExpression", "QueryFilter")
        items = [i for i in sm.dynamo_scan(table) if _matches(p.get("KeyConditionExpression"), i, p)]
        key_names = _index_key_names(sm, table, p.get("IndexName"))
        if len(key_names) > 1:
            items.sort(key=lambda i: _sort_value(i.get(key_names[1])),
                       reverse=p.get("ScanIndexForward") is False)
        return _page(sm, table, items, p, key_names)

    if operation == "Scan":
        p = _with_legacy(p, "FilterExpression", "ScanFilter")
        return _page(sm, table, sm.dynamo_scan(table), p, sm.dynamo_key_names(table))

    if operation == "BatchWriteItem":
        for tbl, requests in (p.get("RequestItems") or {}).items():
            for entry in requests:
                if "PutRequest" in entry:
                    sm.dynamo_put(tbl, entry["PutRequest"]["Item"])
                elif "DeleteRequest" in entry:
                    sm.dynamo_delete(tbl, entry["DeleteRequest"]["Key"])
        return {"UnprocessedItems": {}}

    if operation == "BatchGetItem":
        responses: Dict[str, List[Item]] = {}
        for tbl, spec in (p.get("RequestItems") or {}).items():
            found = [sm.dynamo_get(tbl, k) for k in spec.get("Keys", [])]
            responses[tbl] = [project(i, spec.get("ProjectionExpression"), spec.get("ExpressionAttributeNames"))
                              for i in found if i]
        return {"Responses": responses, "UnprocessedKeys": {}}

    if operation == "TransactWriteItems":
        actions = p.get("TransactItems") or []
        reasons, failed = [], False
        for tx in actions:  # validate every condition before writing anything
            kind, spec = next(iter(tx.items()))
            existing = (sm.dynamo_get(spec["TableName"], spec["Key"]) if spec.get("Key")
                        else sm.dynamo_existing(spec["TableName"], spec.get("Item") or {}))
            try:
                _check_condition(spec, existing)
                reasons.append({"Code": "None"})
            except AwsServiceError:
                failed = True
                reasons.append({"Code": "ConditionalCheckFailed", "Message": "The conditional request failed"})
        if failed:
            raise AwsServiceError(
                "TransactionCanceledException",
                "Transaction cancelled, please refer cancellation reasons for specific reasons "
                f"[{', '.join(r['Code'] for r in reasons)}]",
                CancellationReasons=reasons,
            )
        for tx in actions:
            kind, spec = next(iter(tx.items()))
            spec = {k: v for k, v in spec.items() if k not in ("ConditionExpression", "Expected")}
            if kind == "Put":
                _put(sm, spec)
            elif kind == "Update":
                _update(sm, spec)
            elif kind == "Delete":
                _delete(sm, spec)
        return {}

    if operation == "TransactGetItems":
        out_items = []
        for tx in p.get("TransactItems") or []:
            g = tx.get("Get") or {}
            item = sm.dynamo_get(g.get("TableName", ""), g.get("Key") or {})
            out_items.append({"Item": project(item, g.get("ProjectionExpression"), g.get("ExpressionAttributeNames"))}
                             if item else {})
        return {"Responses": out_items}

    return None
