"""Facade over the storage backends, with one helper family per mocked service.

Everything lives under the workspace directory (``.mockmesh/`` by default)::

    blob/{aws,gcp,azure}/<bucket>/<key>     object stores (S3, GCS, Azure Blob)
    nosql/<provider>/<collection>.json      key/value collections
    cache/...                               ElastiCache / Redis data
    sql/standalone/mockmesh.db              SQLite backend
    audit.log                               one JSON line per storage operation
"""
from __future__ import annotations

import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from mockmesh.core.logger import get_logger
from mockmesh.storage.blob import BlobStorage
from mockmesh.storage.cache import CacheStorage
from mockmesh.storage.nosql import NoSQLStorage
from mockmesh.storage.sql import SQLStorage
from mockmesh.storage.utils import prefixed_name, utc_now

_log = get_logger("storage.manager")

_DEFAULT_WORKSPACE = Path.home() / ".mockmesh"

_DYNAMO_TABLES = "dynamodb_tables"
_SQS_QUEUES = "sqs__queues"

_AV_TYPES = frozenset({"S", "N", "B", "SS", "NS", "BS", "M", "L", "NULL", "BOOL"})
_HASH_KEY_CANDIDATES = ("pk", "PK", "id", "Id", "ID", "key", "Key")
_RANGE_KEY_CANDIDATES = ("sk", "SK", "sort", "range")


class StorageManager:

    def __init__(self, workspace: Optional[Path | str] = None) -> None:
        self.workspace = Path(workspace) if workspace else _DEFAULT_WORKSPACE
        self.sql = SQLStorage(self.workspace)
        self.nosql = NoSQLStorage(self.workspace)
        self.blob = BlobStorage(self.workspace)
        self.cache = CacheStorage(self.workspace)
        self._audit_path = self.workspace / "audit.log"
        self._ready = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    @property
    def ready(self) -> bool:
        return self._ready

    def initialize(self) -> None:
        self.workspace.mkdir(parents=True, exist_ok=True)
        for backend in (self.sql, self.nosql, self.blob, self.cache):
            backend.initialize()
        self._ready = True
        _log.info("StorageManager ready", extra={"mm_workspace": str(self.workspace)})

    def close(self) -> None:
        self.sql.close()
        self._ready = False

    def reset(self) -> None:
        """Delete all stored data (objects, items, messages, audit log). Config and logs are kept."""
        self.nosql.clear()
        self.cache.clear()
        self.blob.clear()
        self.sql.clear()
        try:
            self._audit_path.unlink()
        except FileNotFoundError:
            pass
        _log.info("Storage reset", extra={"mm_workspace": str(self.workspace)})

    def destroy(self) -> None:
        """Remove the whole workspace directory (used for ephemeral workspaces)."""
        self.close()
        shutil.rmtree(self.workspace, ignore_errors=True)

    # ------------------------------------------------------------------
    # Audit log
    # ------------------------------------------------------------------

    def audit(self, service: str, operation: str, **context: Any) -> None:
        entry = {"ts": datetime.now(tz=timezone.utc).isoformat(),
                 "service": service, "operation": operation, **context}
        try:
            with self._audit_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, default=str) + "\n")
        except OSError:
            pass

    def audit_entries(self, service: Optional[str] = None) -> List[Dict[str, Any]]:
        """Parsed audit log, optionally filtered by service."""
        if not self._audit_path.exists():
            return []
        entries = []
        for line in self._audit_path.read_text(encoding="utf-8").splitlines():
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if service is None or entry.get("service") == service:
                entries.append(entry)
        return entries

    # ------------------------------------------------------------------
    # Generic backend access
    # ------------------------------------------------------------------

    def get_backend(self, backend_type: str):
        return {"sql": self.sql, "nosql": self.nosql, "blob": self.blob, "cache": self.cache}.get(backend_type)

    def list_collections(self) -> list:
        return self.nosql.list_collections()

    # ------------------------------------------------------------------
    # S3 (blob backend)
    # ------------------------------------------------------------------

    @staticmethod
    def _s3_bucket(bucket: str) -> str:
        return prefixed_name(bucket, "s3")

    def s3_create_bucket(self, bucket: str) -> None:
        self.blob.create_bucket(self._s3_bucket(bucket))
        self.audit("s3", "CreateBucket", bucket=bucket)

    def s3_delete_bucket(self, bucket: str) -> bool:
        ok = self.blob.delete_bucket(self._s3_bucket(bucket))
        self.audit("s3", "DeleteBucket", bucket=bucket, deleted=ok)
        return ok

    def s3_list_buckets(self) -> List[str]:
        return sorted(b[3:] for b in self.blob.list_buckets() if b.startswith("s3-"))

    def s3_put(self, bucket: str, key: str, body: bytes,
               content_type: str = "application/octet-stream",
               metadata: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        result = self.blob.put_object(self._s3_bucket(bucket), key, body, content_type, metadata)
        self.audit("s3", "PutObject", bucket=bucket, key=key, size=len(body))
        return result

    def s3_get(self, bucket: str, key: str) -> Optional[Dict[str, Any]]:
        result = self.blob.get_object(self._s3_bucket(bucket), key)
        self.audit("s3", "GetObject", bucket=bucket, key=key, found=result is not None)
        return result

    def s3_delete(self, bucket: str, key: str) -> bool:
        ok = self.blob.delete_object(self._s3_bucket(bucket), key)
        self.audit("s3", "DeleteObject", bucket=bucket, key=key, deleted=ok)
        return ok

    def s3_list(self, bucket: str, prefix: str = "") -> List[Dict[str, Any]]:
        objects = self.blob.list_objects(self._s3_bucket(bucket), prefix)
        self.audit("s3", "ListObjectsV2", bucket=bucket, prefix=prefix, count=len(objects))
        return objects

    # ------------------------------------------------------------------
    # DynamoDB (nosql backend, items stored as native AttributeValues)
    # ------------------------------------------------------------------

    @staticmethod
    def _dynamo_col(table: str) -> str:
        return prefixed_name(table, "dynamodb", "--")

    def dynamo_create_table(self, table: str, key_schema: List[Dict[str, str]],
                            attribute_definitions: Optional[List[Dict[str, str]]] = None,
                            **extra: Any) -> Dict[str, Any]:
        meta = {"TableName": table, "KeySchema": key_schema,
                "AttributeDefinitions": attribute_definitions or [],
                "CreationDateTime": utc_now(), **extra}
        self.nosql.put(_DYNAMO_TABLES, table, meta)
        self.audit("dynamodb", "CreateTable", table=table)
        return meta

    def dynamo_describe_table(self, table: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get(_DYNAMO_TABLES, table)

    def dynamo_delete_table(self, table: str) -> bool:
        existed = self.nosql.delete(_DYNAMO_TABLES, table)
        dropped = self.nosql.drop(self._dynamo_col(table))
        self.audit("dynamodb", "DeleteTable", table=table)
        return existed or dropped

    def dynamo_list_tables(self) -> List[str]:
        names = {r["key"] for r in self.nosql.list(_DYNAMO_TABLES)}
        names |= {c[len("dynamodb--"):] for c in self.nosql.list_collections() if c.startswith("dynamodb--")}
        return sorted(names)

    def dynamo_key_names(self, table: str) -> List[str]:
        """Key attribute names from CreateTable (HASH first), or ``[]`` if unknown."""
        meta = self.dynamo_describe_table(table) or {}
        schema = sorted(meta.get("KeySchema") or [], key=lambda k: k.get("KeyType") != "HASH")
        return [k["AttributeName"] for k in schema if "AttributeName" in k]

    def _dynamo_storage_key(self, table: str, attrs: Dict[str, Any], is_key: bool) -> str:
        names = self.dynamo_key_names(table)
        if not names:
            if is_key:
                names = sorted(attrs)
            else:
                names = [next((c for c in _HASH_KEY_CANDIDATES if c in attrs), "")]
                names += [c for c in _RANGE_KEY_CANDIDATES if c in attrs][:1]
                names = [n for n in names if n] or sorted(attrs)[:1]
        # Human-readable: "u-100" for a simple key, "cust-1|2024-05-01" for hash + range.
        parts = []
        for n in names:
            av = attrs.get(n)
            value = next(iter(av.values())) if isinstance(av, dict) and av else av
            parts.append(str(value).replace("|", "\\|"))
        return "|".join(parts) or "unknown"

    def _dynamo_find(self, table: str, key_attrs: Dict[str, Any]) -> "tuple[Optional[str], Optional[Dict[str, Any]]]":
        """Locate an item by key: exact storage key first, then a key-attribute scan."""
        key_attrs = to_attribute_values(key_attrs)
        col = self._dynamo_col(table)
        storage_key = self._dynamo_storage_key(table, key_attrs, is_key=True)
        raw = self.nosql.get(col, storage_key)
        if raw is not None:
            return storage_key, _as_av_item(raw)
        if not key_attrs:
            return None, None

        # Items stored under another key (seeded before CreateTable, numbers written as
        # "1.0" vs "1" …). String/binary keys compare exactly; only numbers and
        # legacy flattened values need the slower AttributeValue comparison.
        exact = all(next(iter(v)) in ("S", "B") for v in key_attrs.values() if isinstance(v, dict) and v)

        def same_key(stored: Any) -> bool:
            if not isinstance(stored, dict):
                return False
            if exact and all(_is_av(stored.get(k)) for k in key_attrs):
                return all(stored.get(k) == v for k, v in key_attrs.items())
            subset = _as_av_item({k: stored[k] for k in key_attrs if k in stored})
            return len(subset) == len(key_attrs) and all(_av_eq(subset[k], v) for k, v in key_attrs.items())

        found = self.nosql.find(col, same_key)
        return (found[0], _as_av_item(found[1])) if found else (None, None)

    def dynamo_put(self, table: str, item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Store an item (AttributeValue form or plain Python values). Returns the replaced item."""
        item = to_attribute_values(item)
        names = self.dynamo_key_names(table)
        col = self._dynamo_col(table)
        if names:
            key_attrs = {n: item[n] for n in names if n in item}
            new_key = self._dynamo_storage_key(table, key_attrs, is_key=True)
            old_key, old = self._dynamo_find(table, key_attrs)
        else:
            new_key = self._dynamo_storage_key(table, item, is_key=False)
            raw = self.nosql.get(col, new_key)
            old_key, old = (new_key, _as_av_item(raw)) if raw is not None else (None, None)
        if old_key and old_key != new_key:
            self.nosql.delete(col, old_key)
        self.nosql.put(col, new_key, item)
        self.audit("dynamodb", "PutItem", table=table, key=new_key)
        return old

    def dynamo_existing(self, table: str, item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """The stored item sharing ``item``'s primary key, if any."""
        item = to_attribute_values(item)
        names = self.dynamo_key_names(table)
        if names:
            return self._dynamo_find(table, {n: item[n] for n in names if n in item})[1]
        raw = self.nosql.get(self._dynamo_col(table), self._dynamo_storage_key(table, item, is_key=False))
        return _as_av_item(raw) if raw is not None else None

    def dynamo_get(self, table: str, key_attrs: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        storage_key, item = self._dynamo_find(table, key_attrs)
        self.audit("dynamodb", "GetItem", table=table, key=storage_key, found=item is not None)
        return item

    def dynamo_delete(self, table: str, key_attrs: Dict[str, Any]) -> bool:
        return self.dynamo_delete_item(table, key_attrs) is not None

    def dynamo_delete_item(self, table: str, key_attrs: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Delete an item and return it (``None`` if it did not exist)."""
        storage_key, item = self._dynamo_find(table, key_attrs)
        if storage_key is not None:
            self.nosql.delete(self._dynamo_col(table), storage_key)
        self.audit("dynamodb", "DeleteItem", table=table, key=storage_key, deleted=item is not None)
        return item

    def dynamo_update(
        self,
        table: str,
        key_attrs: Dict[str, Any],
        expression: str,
        attr_values: Optional[Dict[str, Any]] = None,
        attr_names: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Apply an UpdateExpression (upserting like DynamoDB). Returns the new item."""
        from mockmesh.interceptors.aws.dynamo_expr import apply_update

        key_attrs = to_attribute_values(key_attrs)
        _, existing = self._dynamo_find(table, key_attrs)
        base = existing if existing is not None else dict(key_attrs)
        updated = apply_update(base, expression, attr_names or {}, attr_values or {})
        updated.update(key_attrs)
        self.dynamo_put(table, updated)
        return updated

    def dynamo_scan(self, table: str) -> List[Dict[str, Any]]:
        records = self.nosql.list(self._dynamo_col(table))
        self.audit("dynamodb", "Scan", table=table, count=len(records))
        return [_as_av_item(r["value"]) for r in records]

    # ------------------------------------------------------------------
    # Azure Blob (blob backend)
    # ------------------------------------------------------------------

    @staticmethod
    def _az_container(container: str) -> str:
        return prefixed_name(container, "az")

    def az_blob_put(self, container: str, blob_name: str, data: bytes,
                    content_type: str = "application/octet-stream",
                    metadata: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        result = self.blob.put_object(self._az_container(container), blob_name, data, content_type, metadata)
        self.audit("azure_blob", "upload_blob", container=container, blob=blob_name, size=len(data))
        return result

    def az_blob_get(self, container: str, blob_name: str) -> Optional[Dict[str, Any]]:
        result = self.blob.get_object(self._az_container(container), blob_name)
        self.audit("azure_blob", "download_blob", container=container, blob=blob_name,
                   found=result is not None)
        return result

    def az_container_create(self, container: str) -> None:
        self.blob.create_bucket(self._az_container(container))

    def az_container_exists(self, container: str) -> bool:
        return self.blob.bucket_exists(self._az_container(container))

    def az_container_delete(self, container: str) -> bool:
        return self.blob.delete_bucket(self._az_container(container))

    def az_container_list(self) -> List[str]:
        prefix = self._az_container("")
        return sorted(b[len(prefix):] for b in self.blob.list_buckets() if b.startswith(prefix))

    def az_blob_list(self, container: str, prefix: str = "") -> List[Dict[str, Any]]:
        return self.blob.list_objects(self._az_container(container), prefix)

    def az_blob_delete(self, container: str, blob_name: str) -> bool:
        ok = self.blob.delete_object(self._az_container(container), blob_name)
        self.audit("azure_blob", "delete_blob", container=container, blob=blob_name, deleted=ok)
        return ok

    # ------------------------------------------------------------------
    # GCS (blob backend)
    # ------------------------------------------------------------------

    @staticmethod
    def _gcs_bucket(bucket: str) -> str:
        return prefixed_name(bucket, "gcs")

    def gcs_put(self, bucket: str, key: str, body: bytes,
                content_type: str = "application/octet-stream",
                metadata: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        result = self.blob.put_object(self._gcs_bucket(bucket), key, body, content_type, metadata)
        self.audit("gcs", "insert", bucket=bucket, key=key, size=len(body))
        return result

    def gcs_get(self, bucket: str, key: str) -> Optional[Dict[str, Any]]:
        result = self.blob.get_object(self._gcs_bucket(bucket), key)
        self.audit("gcs", "get", bucket=bucket, key=key, found=result is not None)
        return result

    def gcs_delete(self, bucket: str, key: str) -> bool:
        ok = self.blob.delete_object(self._gcs_bucket(bucket), key)
        self.audit("gcs", "delete", bucket=bucket, key=key, deleted=ok)
        return ok

    def gcs_list(self, bucket: str, prefix: str = "") -> List[Dict[str, Any]]:
        objects = self.blob.list_objects(self._gcs_bucket(bucket), prefix)
        self.audit("gcs", "list", bucket=bucket, prefix=prefix, count=len(objects))
        return objects

    # ------------------------------------------------------------------
    # Cosmos DB (nosql backend)
    # ------------------------------------------------------------------

    @staticmethod
    def _cosmos_col(container: str) -> str:
        return prefixed_name(container, "cosmos", "--")

    def cosmos_upsert(self, container: str, item: Dict[str, Any]) -> Dict[str, Any]:
        key = str(item.get("id", item.get("_id", "unknown")))
        self.nosql.put(self._cosmos_col(container), key, item)
        self.audit("cosmosdb", "upsert_item", container=container, id=key)
        return {**item, "_etag": f'"{key[:8]}-mock"'}

    def cosmos_get(self, container: str, item_id: str) -> Optional[Dict[str, Any]]:
        item = self.nosql.get(self._cosmos_col(container), item_id)
        self.audit("cosmosdb", "read_item", container=container, id=item_id, found=item is not None)
        return item

    # ------------------------------------------------------------------
    # SQS (nosql backend, queue semantics)
    # ------------------------------------------------------------------

    def sqs_create_queue(self, queue_name: str, url: str, attributes: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        existing = self.nosql.get(_SQS_QUEUES, queue_name)
        if existing:
            return existing
        entry = {"QueueName": queue_name, "QueueUrl": url,
                 "Attributes": attributes or {}, "CreatedTimestamp": utc_now()}
        self.nosql.put(_SQS_QUEUES, queue_name, entry)
        self.audit("sqs", "CreateQueue", queue=queue_name)
        return entry

    def sqs_get_queue(self, queue_name: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get(_SQS_QUEUES, queue_name)

    def sqs_delete_queue(self, queue_name: str) -> bool:
        existed = self.nosql.delete(_SQS_QUEUES, queue_name)
        self.nosql.drop(f"sqs_{queue_name}")
        self.audit("sqs", "DeleteQueue", queue=queue_name)
        return existed

    def sqs_list_queues(self) -> List[str]:
        names = {r["key"] for r in self.nosql.list(_SQS_QUEUES)}
        names |= {c[4:] for c in self.nosql.list_collections()
                  if c.startswith("sqs_") and c != _SQS_QUEUES}
        return sorted(names)

    def sqs_enqueue(self, queue_name: str, message_id: str, body: str,
                    attributes: Optional[Dict[str, Any]] = None) -> None:
        record = {"MessageId": message_id, "Body": body, "status": "queued", "SentTimestamp": utc_now()}
        if attributes:
            record["MessageAttributes"] = attributes
        self.nosql.put(f"sqs_{queue_name}", message_id, record)
        self.audit("sqs", "SendMessage", queue=queue_name, message_id=message_id)

    def sqs_dequeue(self, queue_name: str) -> Optional[Dict[str, Any]]:
        records = self.nosql.query(f"sqs_{queue_name}", status="queued")
        if not records:
            return None
        record = records[0]
        updated = {**record["value"], "status": "in-flight",
                   "ReceiveCount": int(record["value"].get("ReceiveCount", 0)) + 1}
        self.nosql.put(f"sqs_{queue_name}", record["key"], updated)
        self.audit("sqs", "ReceiveMessage", queue=queue_name, message_id=record["key"])
        return updated

    def sqs_requeue(self, queue_name: str, message_id: str) -> bool:
        col = f"sqs_{queue_name}"
        record = self.nosql.get(col, message_id)
        if not record:
            return False
        self.nosql.put(col, message_id, {**record, "status": "queued"})
        return True

    def sqs_delete_message(self, queue_name: str, message_id: str) -> bool:
        return self.nosql.delete(f"sqs_{queue_name}", message_id)

    def sqs_purge(self, queue_name: str) -> None:
        self.nosql.drop(f"sqs_{queue_name}")

    def sqs_count(self, queue_name: str, status: str = "queued") -> int:
        return len(self.nosql.query(f"sqs_{queue_name}", status=status))

    # ------------------------------------------------------------------
    # MongoDB (nosql backend)
    # ------------------------------------------------------------------

    def mongo_insert(self, db: str, collection: str, doc_id: str, document: Dict[str, Any]) -> None:
        self.nosql.put(f"mongo--{db}--{collection}", doc_id, document)
        self.audit("mongodb", "insert", db=db, collection=collection, id=doc_id)

    def mongo_find(self, db: str, collection: str, key: str = "") -> Optional[Dict[str, Any]]:
        return self.nosql.get(f"mongo--{db}--{collection}", key) if key else None

    def mongo_find_all(self, db: str, collection: str) -> List[Dict[str, Any]]:
        return [r["value"] for r in self.nosql.list(f"mongo--{db}--{collection}")]

    def mongo_delete(self, db: str, collection: str, key: str) -> bool:
        ok = self.nosql.delete(f"mongo--{db}--{collection}", key)
        self.audit("mongodb", "delete", db=db, collection=collection, id=key)
        return ok

    # ------------------------------------------------------------------
    # Redis (cache backend)
    # ------------------------------------------------------------------

    def redis_set(self, db: int, key: str, value: Any, ttl: float = -1) -> None:
        """Seed a Redis key: a string/bytes/number, a ``dict`` (hash), ``list`` or ``set``.

        A raw entry (``{"type": "string", "value": ..., "ttl": -1}``) is stored as-is.
        """
        if isinstance(value, dict) and value.get("type") in _REDIS_TYPES and "value" in value:
            entry = dict(value)
        elif isinstance(value, dict):
            entry = {"type": "hash", "value": {_redis_text(k): _redis_text(v) for k, v in value.items()}}
        elif isinstance(value, (list, tuple)):
            entry = {"type": "list", "value": [_redis_text(v) for v in value]}
        elif isinstance(value, (set, frozenset)):
            entry = {"type": "set", "value": sorted(_redis_text(v) for v in value)}
        else:
            entry = {"type": "string", "value": _redis_text(value)}
        entry.setdefault("ttl", ttl)
        if entry["ttl"] is not None and entry["ttl"] >= 0 and entry.get("expires_at") is None:
            entry["expires_at"] = time.time() + entry["ttl"]
        self.cache.put(f"redis_{db}", _redis_text(key), entry)

    def redis_get(self, db: int, key: str) -> Optional[Dict[str, Any]]:
        return self.cache.get(f"redis_{db}", key)

    def redis_delete(self, db: int, key: str) -> bool:
        return self.cache.delete(f"redis_{db}", key)

    def redis_keys(self, db: int) -> List[str]:
        return [r["key"] for r in self.cache.list(f"redis_{db}")]

    def redis_flush(self, db: int) -> None:
        self.cache.drop(f"redis_{db}")

    # ------------------------------------------------------------------
    # SSM Parameter Store (nosql backend)
    # ------------------------------------------------------------------

    def ssm_put(self, name: str, value: str, param_type: str = "String", version: int = 1) -> None:
        self.nosql.put("ssm_params", name, {"Name": name, "Value": value, "Type": param_type,
                                            "Version": version, "LastModifiedDate": utc_now()})
        self.audit("ssm", "PutParameter", name=name, type=param_type)

    def ssm_get(self, name: str) -> Optional[Dict[str, Any]]:
        item = self.nosql.get("ssm_params", name)
        self.audit("ssm", "GetParameter", name=name, found=item is not None)
        return item

    def ssm_delete(self, name: str) -> bool:
        ok = self.nosql.delete("ssm_params", name)
        self.audit("ssm", "DeleteParameter", name=name, deleted=ok)
        return ok

    def ssm_get_by_path(self, path: str, recursive: bool = True) -> List[Dict[str, Any]]:
        prefix = path if path.endswith("/") else path + "/"
        result = []
        for r in self.nosql.list("ssm_params"):
            name = r["value"].get("Name", "")
            if not (name.startswith(prefix) or path == "/"):
                continue
            if not recursive and "/" in name[len(prefix):]:
                continue
            result.append(r["value"])
        self.audit("ssm", "GetParametersByPath", path=path, count=len(result))
        return result

    # ------------------------------------------------------------------
    # Secrets Manager (nosql backend)
    # ------------------------------------------------------------------

    def secret_put(self, name: str, secret_string: str, arn: Optional[str] = None) -> Dict[str, Any]:
        import uuid

        if arn is None:
            existing = self.nosql.get("secretsmanager", name) or {}
            arn = existing.get("ARN") or f"arn:aws:secretsmanager:us-east-1:123456789012:secret:{name}"
        entry = {"Name": name, "ARN": arn, "SecretString": secret_string,
                 "VersionId": str(uuid.uuid4()), "CreatedDate": utc_now()}
        self.nosql.put("secretsmanager", name, entry)
        self.audit("secretsmanager", "PutSecret", name=name)
        return entry

    def secret_get(self, secret_id: str) -> Optional[Dict[str, Any]]:
        item = self.nosql.get("secretsmanager", secret_id)
        if item is None and secret_id.startswith("arn:"):
            item = next((r["value"] for r in self.nosql.list("secretsmanager")
                         if r["value"].get("ARN") == secret_id), None)
        self.audit("secretsmanager", "GetSecretValue", name=secret_id, found=item is not None)
        return item

    def secret_delete(self, secret_id: str) -> Optional[Dict[str, Any]]:
        item = self.secret_get(secret_id)
        if item is not None:
            self.nosql.delete("secretsmanager", item["Name"])
        return item

    def secret_list(self) -> List[Dict[str, Any]]:
        return [r["value"] for r in self.nosql.list("secretsmanager")]

    # ------------------------------------------------------------------
    # ElastiCache (cache backend)
    # ------------------------------------------------------------------

    def cache_cluster_put(self, cluster_id: str, attrs: Dict[str, Any]) -> None:
        self.cache.put("clusters", cluster_id, attrs)
        self.audit("elasticache", "CreateCacheCluster", cluster_id=cluster_id)

    def cache_cluster_get(self, cluster_id: str) -> Optional[Dict[str, Any]]:
        item = self.cache.get("clusters", cluster_id)
        self.audit("elasticache", "DescribeCacheCluster", cluster_id=cluster_id, found=item is not None)
        return item

    def cache_cluster_delete(self, cluster_id: str) -> bool:
        return self.cache.delete("clusters", cluster_id)

    def cache_cluster_list(self) -> List[Dict[str, Any]]:
        return [r["value"] for r in self.cache.list("clusters")]

    def cache_rg_put(self, rg_id: str, attrs: Dict[str, Any]) -> None:
        self.cache.put("replication_groups", rg_id, attrs)
        self.audit("elasticache", "CreateReplicationGroup", rg_id=rg_id)

    def cache_rg_get(self, rg_id: str) -> Optional[Dict[str, Any]]:
        item = self.cache.get("replication_groups", rg_id)
        self.audit("elasticache", "DescribeReplicationGroup", rg_id=rg_id, found=item is not None)
        return item

    def cache_rg_delete(self, rg_id: str) -> bool:
        return self.cache.delete("replication_groups", rg_id)

    def cache_rg_list(self) -> List[Dict[str, Any]]:
        return [r["value"] for r in self.cache.list("replication_groups")]

    # ------------------------------------------------------------------
    # RDS (nosql backend): rds_<resource>_{put,get,delete,list}
    # ------------------------------------------------------------------

    def _rds_put(self, collection: str, identifier: str, attrs: Dict[str, Any], audit: bool) -> None:
        self.nosql.put(collection, identifier, attrs)
        if audit:
            self.audit("rds", f"put_{collection[4:].rstrip('s')}", identifier=identifier)

    def _rds_list(self, collection: str, prefix: str = "") -> List[Dict[str, Any]]:
        return [r["value"] for r in self.nosql.list(collection, prefix=prefix)]

    def rds_instance_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_instances", identifier, attrs, audit=True)

    def rds_instance_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_instances", identifier)

    def rds_instance_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_instances", identifier)

    def rds_instance_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_instances", prefix)

    def rds_cluster_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_clusters", identifier, attrs, audit=True)

    def rds_cluster_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_clusters", identifier)

    def rds_cluster_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_clusters", identifier)

    def rds_cluster_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_clusters", prefix)

    def rds_snapshot_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_snapshots", identifier, attrs, audit=True)

    def rds_snapshot_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_snapshots", identifier)

    def rds_snapshot_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_snapshots", identifier)

    def rds_snapshot_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_snapshots", prefix)

    def rds_param_group_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_param_groups", identifier, attrs, audit=False)

    def rds_param_group_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_param_groups", identifier)

    def rds_param_group_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_param_groups", identifier)

    def rds_param_group_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_param_groups", prefix)

    def rds_subnet_group_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_subnet_groups", identifier, attrs, audit=False)

    def rds_subnet_group_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_subnet_groups", identifier)

    def rds_subnet_group_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_subnet_groups", identifier)

    def rds_subnet_group_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_subnet_groups", prefix)

    def rds_option_group_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_option_groups", identifier, attrs, audit=False)

    def rds_option_group_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_option_groups", identifier)

    def rds_option_group_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_option_groups", identifier)

    def rds_option_group_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_option_groups", prefix)

    def rds_proxy_put(self, identifier: str, attrs: Dict[str, Any]) -> None:
        self._rds_put("rds_proxies", identifier, attrs, audit=False)

    def rds_proxy_get(self, identifier: str) -> Optional[Dict[str, Any]]:
        return self.nosql.get("rds_proxies", identifier)

    def rds_proxy_delete(self, identifier: str) -> bool:
        return self.nosql.delete("rds_proxies", identifier)

    def rds_proxy_list(self, prefix: str = "") -> List[Dict[str, Any]]:
        return self._rds_list("rds_proxies", prefix)


# ---------------------------------------------------------------------------
# DynamoDB AttributeValue helpers
# ---------------------------------------------------------------------------

def _is_av(value: Any) -> bool:
    return isinstance(value, dict) and len(value) == 1 and next(iter(value)) in _AV_TYPES


def _av_eq(a: Any, b: Any) -> bool:
    from mockmesh.interceptors.aws.dynamo_expr import av_equal

    return av_equal(a, b)


def to_attribute_values(item: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Return ``item`` in AttributeValue form, serializing plain Python values if needed."""
    if not item:
        return {}
    if all(_is_av(v) for v in item.values()):
        return dict(item)
    return {k: v if _is_av(v) else _serialize(v) for k, v in item.items()}


def _serialize(value: Any) -> Dict[str, Any]:
    from decimal import Decimal

    if value is None:
        return {"NULL": True}
    if isinstance(value, bool):
        return {"BOOL": value}
    if isinstance(value, (int, float, Decimal)):
        return {"N": str(value)}
    if isinstance(value, str):
        return {"S": value}
    if isinstance(value, (bytes, bytearray)):
        import base64

        return {"B": base64.b64encode(bytes(value)).decode()}
    if isinstance(value, dict):
        return {"M": {k: _serialize(v) for k, v in value.items()}}
    if isinstance(value, (set, frozenset)):
        values = list(value)
        if all(isinstance(v, str) for v in values):
            return {"SS": values}
        return {"NS": [str(v) for v in values]}
    if isinstance(value, (list, tuple)):
        return {"L": [_serialize(v) for v in value]}
    return {"S": str(value)}


def _as_av_item(stored: Dict[str, Any]) -> Dict[str, Any]:
    """Items written by MockMesh < 0.2 were stored flattened; convert them back."""
    if all(_is_av(v) for v in stored.values()):
        return stored
    return {k: v if _is_av(v) else _serialize(v) for k, v in stored.items()}


# Retained for compatibility with code importing it from here.
def apply_update_expression(existing_flat: Dict[str, Any], expression: str,
                            attr_values: Dict[str, Any], attr_names: Dict[str, str]) -> Dict[str, Any]:
    from mockmesh.interceptors.aws.dynamo_expr import apply_update

    return apply_update(to_attribute_values(existing_flat), expression, attr_names, attr_values)


_REDIS_TYPES = frozenset({"string", "hash", "list", "set"})


def _redis_text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", "surrogateescape")
    return str(value)
