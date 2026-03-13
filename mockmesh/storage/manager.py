"""
mockmesh.storage.manager
~~~~~~~~~~~~~~~~~~~~~~~~
:class:`StorageManager` is the single façade that interceptors use to
persist and retrieve data.

It owns one instance of each storage backend and initialises them when
MockMesh starts.  The ``.mockmesh/`` workspace is created automatically.

Workspace layout::

    .mockmesh/                        ← configurable root
    ├── sql/
    │   └── mockmesh.db               ← SQLite database
    ├── nosql/
    │   ├── <collection>.json         ← one JSON file per NoSQL collection
    │   └── …
    ├── blob/
    │   ├── <bucket>/
    │   │   └── <object-key>          ← raw bytes
    │   └── …
    ├── cache/
    │   ├── clusters.json             ← ElastiCache cluster records
    │   ├── replication_groups.json
    │   └── …
    └── audit.log                     ← append-only JSONL audit log

Convenience helpers
-------------------
The manager exposes higher-level helpers (``s3_put``, ``s3_get``,
``dynamo_put``, ``dynamo_get``, etc.) so interceptors read like intent, not
storage boilerplate.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from mockmesh.core.logger import get_logger
from mockmesh.storage.blob import BlobStorage
from mockmesh.storage.cache import CacheStorage
from mockmesh.storage.nosql import NoSQLStorage
from mockmesh.storage.sql import SQLStorage

_log = get_logger("storage.manager")

_DEFAULT_WORKSPACE = Path.home() / ".mockmesh"


class StorageManager:
    """Orchestrates SQL, NoSQL and Blob storage backends.

    Args:
        workspace: Root directory for all persisted data.
                   Defaults to ``~/.mockmesh``.
    """

    def __init__(self, workspace: Optional[Path | str] = None) -> None:
        self.workspace = Path(workspace) if workspace else _DEFAULT_WORKSPACE
        self.sql   = SQLStorage(self.workspace)
        self.nosql = NoSQLStorage(self.workspace)
        self.blob  = BlobStorage(self.workspace)
        self.cache = CacheStorage(self.workspace)
        self._audit_path = self.workspace / "audit.log"
        self._ready = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        """Create workspace directories and initialise all backends."""
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.sql.initialize()
        self.nosql.initialize()
        self.blob.initialize()
        self.cache.initialize()
        self._ready = True
        _log.info(
            "StorageManager ready",
            extra={"mm_workspace": str(self.workspace)},
        )

    def close(self) -> None:
        """Close all backend connections."""
        self.sql.close()
        self._ready = False
        _log.info("StorageManager closed")

    # ------------------------------------------------------------------
    # Audit log
    # ------------------------------------------------------------------

    def audit(self, service: str, operation: str, **context: Any) -> None:
        """Append one line to the append-only JSONL audit log.

        Args:
            service:   e.g. ``"s3"``, ``"dynamodb"``, ``"http"``.
            operation: e.g. ``"PutObject"``, ``"GetItem"``.
            **context: Additional key-value pairs to include.
        """
        entry = {
            "ts":        datetime.now(tz=timezone.utc).isoformat(),
            "service":   service,
            "operation": operation,
            **context,
        }
        try:
            with self._audit_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry) + "\n")
        except OSError:
            pass

    # ------------------------------------------------------------------
    # S3-compatible helpers (blob backend)
    # ------------------------------------------------------------------

    def s3_put(self, bucket: str, key: str, body: bytes,
               content_type: str = "application/octet-stream",
               metadata: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """Store an S3-style object locally."""
        result = self.blob.put_object(bucket, key, body, content_type, metadata)
        self.audit("s3", "PutObject", bucket=bucket, key=key, size=len(body))
        return result

    def s3_get(self, bucket: str, key: str) -> Optional[Dict[str, Any]]:
        """Retrieve an S3-style object from local storage."""
        result = self.blob.get_object(bucket, key)
        self.audit("s3", "GetObject", bucket=bucket, key=key,
                   found=result is not None)
        return result

    def s3_delete(self, bucket: str, key: str) -> bool:
        ok = self.blob.delete_object(bucket, key)
        self.audit("s3", "DeleteObject", bucket=bucket, key=key, deleted=ok)
        return ok

    def s3_list(self, bucket: str, prefix: str = "") -> List[Dict[str, Any]]:
        objects = self.blob.list_objects(bucket, prefix)
        self.audit("s3", "ListObjectsV2", bucket=bucket, prefix=prefix,
                   count=len(objects))
        return objects

    # ------------------------------------------------------------------
    # DynamoDB-compatible helpers (nosql backend)
    # ------------------------------------------------------------------

    def dynamo_put(self, table: str, item: Dict[str, Any]) -> None:
        """Write a DynamoDB-style item to the NoSQL store."""
        # Flatten DynamoDB attribute format: {"S": "value"} → "value"
        flat = _flatten_dynamo(item)
        key = _dynamo_key(flat)
        self.nosql.put(table, key, flat)
        self.audit("dynamodb", "PutItem", table=table, key=key)

    def dynamo_get(self, table: str, key_attrs: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Read a DynamoDB-style item from the NoSQL store."""
        flat_key = _dynamo_key(_flatten_dynamo(key_attrs))
        item = self.nosql.get(table, flat_key)
        self.audit("dynamodb", "GetItem", table=table, key=flat_key,
                   found=item is not None)
        if item is None:
            return None
        return _unflatten_dynamo(item)

    def dynamo_delete(self, table: str, key_attrs: Dict[str, Any]) -> bool:
        flat_key = _dynamo_key(_flatten_dynamo(key_attrs))
        ok = self.nosql.delete(table, flat_key)
        self.audit("dynamodb", "DeleteItem", table=table, key=flat_key, deleted=ok)
        return ok

    def dynamo_update(
        self,
        table: str,
        key_attrs: Dict[str, Any],
        expression: str,
        attr_values: Optional[Dict[str, Any]] = None,
        attr_names:  Optional[Dict[str, str]] = None,
    ) -> None:
        """Fetch an item, apply a DynamoDB UpdateExpression, and save it back.

        Supports SET and REMOVE clauses.  ``ExpressionAttributeNames``
        aliases (``#field``) and ``ExpressionAttributeValues`` placeholders
        (``:val``) are both resolved before the expression is applied.

        Parameters
        ----------
        table:       DynamoDB table name.
        key_attrs:   Primary-key attributes in DynamoDB typed format.
        expression:  UpdateExpression string, e.g. ``\"SET #n = :n, qty = :q\"``.
        attr_values: ``ExpressionAttributeValues`` dict (DynamoDB typed).
        attr_names:  ``ExpressionAttributeNames`` dict (alias → field name).
        """
        existing = self.dynamo_get(table, key_attrs) or {}
        flat     = _flatten_dynamo(existing)
        updated  = apply_update_expression(
            flat,
            expression,
            attr_values or {},
            attr_names  or {},
        )
        self.nosql.put(table, _dynamo_key(flat), updated)
        self.audit("dynamodb", "UpdateItem", table=table)

    def dynamo_query(self, table: str, **filters: Any) -> List[Dict[str, Any]]:
        records = self.nosql.query(table, **filters)
        self.audit("dynamodb", "Query", table=table, count=len(records))
        return [_unflatten_dynamo(r["value"]) for r in records]

    def dynamo_scan(self, table: str) -> List[Dict[str, Any]]:
        records = self.nosql.list(table)
        self.audit("dynamodb", "Scan", table=table, count=len(records))
        return [_unflatten_dynamo(r["value"]) for r in records]

    # ------------------------------------------------------------------
    # Azure Blob helpers (blob backend, same backend different naming)
    # ------------------------------------------------------------------

    def az_blob_put(self, container: str, blob_name: str, data: bytes,
                    content_type: str = "application/octet-stream") -> Dict[str, Any]:
        result = self.blob.put_object(container, blob_name, data, content_type)
        self.audit("azure_blob", "upload_blob", container=container,
                   blob=blob_name, size=len(data))
        return result

    def az_blob_get(self, container: str, blob_name: str) -> Optional[Dict[str, Any]]:
        result = self.blob.get_object(container, blob_name)
        self.audit("azure_blob", "download_blob", container=container,
                   blob=blob_name, found=result is not None)
        return result

    def az_blob_delete(self, container: str, blob_name: str) -> bool:
        ok = self.blob.delete_object(container, blob_name)
        self.audit("azure_blob", "delete_blob", container=container,
                   blob=blob_name, deleted=ok)
        return ok

    # ------------------------------------------------------------------
    # CosmosDB-compatible helpers (nosql backend)
    # ------------------------------------------------------------------

    def cosmos_upsert(self, container: str, item: Dict[str, Any]) -> Dict[str, Any]:
        key = str(item.get("id", item.get("_id", "unknown")))
        self.nosql.put(container, key, item)
        self.audit("cosmosdb", "upsert_item", container=container, id=key)
        return {**item, "_etag": f'"{key[:8]}-mock"'}

    def cosmos_get(self, container: str, item_id: str) -> Optional[Dict[str, Any]]:
        item = self.nosql.get(container, item_id)
        self.audit("cosmosdb", "read_item", container=container, id=item_id,
                   found=item is not None)
        return item

    def cosmos_query(self, container: str, query: str = "",
                     **filters: Any) -> List[Dict[str, Any]]:
        records = self.nosql.query(container, **filters)
        self.audit("cosmosdb", "query_items", container=container,
                   count=len(records))
        return [r["value"] for r in records]

    # ------------------------------------------------------------------
    # SQS / messaging helper (nosql backend, queue semantics)
    # ------------------------------------------------------------------

    def sqs_enqueue(self, queue_name: str, message_id: str,
                    body: str) -> None:
        self.nosql.put(f"sqs_{queue_name}", message_id,
                       {"MessageId": message_id, "Body": body, "status": "queued"})
        self.audit("sqs", "SendMessage", queue=queue_name, message_id=message_id)

    def sqs_dequeue(self, queue_name: str) -> Optional[Dict[str, Any]]:
        records = self.nosql.query(f"sqs_{queue_name}", status="queued")
        if not records:
            return None
        record = records[0]
        # mark as in-flight
        updated = {**record["value"], "status": "in-flight"}
        self.nosql.put(f"sqs_{queue_name}", record["key"], updated)
        self.audit("sqs", "ReceiveMessage", queue=queue_name,
                   message_id=record["key"])
        return updated

    # ------------------------------------------------------------------
    # Generic backend access
    # ------------------------------------------------------------------

    def get_backend(self, backend_type: str):
        """Return the backend instance by type string.

        Args:
            backend_type: ``"sql"``, ``"nosql"``, ``"blob"``, or ``"cache"``.
        """
        return {"sql": self.sql, "nosql": self.nosql,
                "blob": self.blob, "cache": self.cache}.get(backend_type)

    def list_collections(self) -> list:
        """Return names of all NoSQL collections currently on disk."""
        return self.nosql.list_collections()

    # ------------------------------------------------------------------
    # SSM Parameter Store helpers (nosql backend)
    # ------------------------------------------------------------------

    def ssm_put(self, name: str, value: str, param_type: str = "String",
                version: int = 1) -> None:
        """Write an SSM parameter to local storage."""
        self.nosql.put("ssm_params", name,
                       {"Name": name, "Value": value, "Type": param_type,
                        "Version": version})
        self.audit("ssm", "PutParameter", name=name, type=param_type)

    def ssm_get(self, name: str) -> Optional[Dict[str, Any]]:
        """Read an SSM parameter from local storage. Returns None if not found."""
        item = self.nosql.get("ssm_params", name)
        self.audit("ssm", "GetParameter", name=name, found=item is not None)
        return item

    def ssm_get_by_path(self, path: str) -> List[Dict[str, Any]]:
        """List SSM parameters whose Name starts with path."""
        all_records = self.nosql.list("ssm_params")
        result = [r["value"] for r in all_records
                  if r["value"].get("Name", "").startswith(path)]
        self.audit("ssm", "GetParametersByPath", path=path, count=len(result))
        return result

    # ------------------------------------------------------------------
    # SecretsManager helpers (nosql backend)
    # ------------------------------------------------------------------

    def secret_put(self, name: str, secret_string: str,
                   arn: Optional[str] = None) -> Dict[str, Any]:
        """Store a secret in local storage (create or update)."""
        if arn is None:
            arn = f"arn:aws:secretsmanager:us-east-1:123456789012:secret:{name}"
        entry = {"Name": name, "ARN": arn, "SecretString": secret_string,
                 "VersionId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890"}
        self.nosql.put("secretsmanager", name, entry)
        self.audit("secretsmanager", "PutSecret", name=name)
        return entry

    def secret_get(self, secret_id: str) -> Optional[Dict[str, Any]]:
        """Read a secret from local storage. Returns None if not found."""
        item = self.nosql.get("secretsmanager", secret_id)
        self.audit("secretsmanager", "GetSecretValue", name=secret_id,
                   found=item is not None)
        return item

    # ------------------------------------------------------------------
    # ElastiCache helpers (cache backend — dedicated cache/ directory)
    # ------------------------------------------------------------------

    def cache_cluster_put(self, cluster_id: str, attrs: Dict[str, Any]) -> None:
        """Persist a cache cluster record to .mockmesh/cache/."""
        self.cache.put("clusters", cluster_id, attrs)
        self.audit("elasticache", "CreateCacheCluster", cluster_id=cluster_id)

    def cache_cluster_get(self, cluster_id: str) -> Optional[Dict[str, Any]]:
        """Read a cache cluster record. Returns None if not found."""
        item = self.cache.get("clusters", cluster_id)
        self.audit("elasticache", "DescribeCacheCluster", cluster_id=cluster_id,
                   found=item is not None)
        return item

    def cache_cluster_list(self) -> List[Dict[str, Any]]:
        records = self.cache.list("clusters")
        return [r["value"] for r in records]

    def cache_rg_put(self, rg_id: str, attrs: Dict[str, Any]) -> None:
        """Persist a replication group record to .mockmesh/cache/."""
        self.cache.put("replication_groups", rg_id, attrs)
        self.audit("elasticache", "CreateReplicationGroup", rg_id=rg_id)

    def cache_rg_get(self, rg_id: str) -> Optional[Dict[str, Any]]:
        """Read a replication group record. Returns None if not found."""
        item = self.cache.get("replication_groups", rg_id)
        self.audit("elasticache", "DescribeReplicationGroup", rg_id=rg_id,
                   found=item is not None)
        return item

    def cache_rg_list(self) -> List[Dict[str, Any]]:
        records = self.cache.list("replication_groups")
        return [r["value"] for r in records]


# ---------------------------------------------------------------------------
# DynamoDB attribute format helpers
# ---------------------------------------------------------------------------

def _flatten_dynamo(item: Dict[str, Any]) -> Dict[str, Any]:
    """Convert DynamoDB typed attrs ``{"field": {"S": "val"}}`` → ``{"field": "val"}``."""
    result = {}
    for k, v in item.items():
        if isinstance(v, dict) and len(v) == 1:
            type_key = next(iter(v))
            if type_key in ("S", "N", "BOOL", "NULL", "B"):
                raw = v[type_key]
                result[k] = float(raw) if type_key == "N" else raw
                continue
        result[k] = v
    return result


def _unflatten_dynamo(item: Dict[str, Any]) -> Dict[str, Any]:
    """Convert flat dict back to DynamoDB typed attribute format."""
    result = {}
    for k, v in item.items():
        if isinstance(v, bool):
            result[k] = {"BOOL": v}
        elif isinstance(v, (int, float)):
            result[k] = {"N": str(v)}
        elif v is None:
            result[k] = {"NULL": True}
        else:
            result[k] = {"S": str(v)}
    return result


def _dynamo_key(flat: Dict[str, Any]) -> str:
    """Derive a storage key from the first plausible primary-key field."""
    for candidate in ("id", "pk", "key", "Id", "PK"):
        if candidate in flat:
            return str(flat[candidate])
    # fall back to first key alphabetically
    return str(flat.get(sorted(flat.keys())[0], "unknown")) if flat else "unknown"


# ---------------------------------------------------------------------------
# DynamoDB UpdateExpression interpreter
# ---------------------------------------------------------------------------

import re as _re


def apply_update_expression(
    existing_flat: Dict[str, Any],
    expression: str,
    attr_values: Dict[str, Any],
    attr_names: Dict[str, str],
) -> Dict[str, Any]:
    """Apply a DynamoDB UpdateExpression to an already-flattened item dict.

    Supports **SET** and **REMOVE** clauses.  The two DynamoDB substitution
    maps are resolved before any field is written:

    * ``ExpressionAttributeNames`` (``{"#n": "name"}``) — field-name aliases
      that avoid reserved-word conflicts.  A token like ``#n`` on the left-
      hand side of an assignment is looked up here to get the real field name.

    * ``ExpressionAttributeValues`` (``{":n": {"S": "Widget A"}}``) — value
      placeholders on the right-hand side.  They are flattened from DynamoDB
      typed format before comparison.

    Parameters
    ----------
    existing_flat:
        The current item already flattened (DynamoDB types stripped).
    expression:
        Raw UpdateExpression string, e.g. ``"SET #n = :n, qty = :q"``.
    attr_values:
        ``ExpressionAttributeValues`` in DynamoDB typed format.
    attr_names:
        ``ExpressionAttributeNames`` mapping (alias → real name).

    Returns
    -------
    Updated copy of *existing_flat*.
    """
    if not expression:
        return dict(existing_flat)

    flat_vals = _flatten_dynamo(attr_values) if attr_values else {}
    result    = dict(existing_flat)

    # ── SET clause ────────────────────────────────────────────────────────
    set_m = _re.search(
        r'\bSET\b(.*?)(?:\bREMOVE\b|\bADD\b|\bDELETE\b|$)',
        expression, _re.IGNORECASE | _re.DOTALL,
    )
    if set_m:
        for assignment in set_m.group(1).split(','):
            parts = assignment.split('=', 1)
            if len(parts) != 2:
                continue
            lhs = parts[0].strip()
            rhs = parts[1].strip()
            # Resolve #alias → real field name; fall back to literal token
            field = attr_names.get(lhs, lhs)
            if rhs in flat_vals:
                result[field] = flat_vals[rhs]

    # ── REMOVE clause ─────────────────────────────────────────────────────
    rem_m = _re.search(
        r'\bREMOVE\b(.*?)(?:\bSET\b|\bADD\b|\bDELETE\b|$)',
        expression, _re.IGNORECASE | _re.DOTALL,
    )
    if rem_m:
        for token in rem_m.group(1).split(','):
            field = attr_names.get(token.strip(), token.strip())
            result.pop(field, None)

    return result
