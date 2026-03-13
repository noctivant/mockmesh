"""
mockmesh.storage.blob
~~~~~~~~~~~~~~~~~~~~~
Local filesystem-backed blob/object storage.

Mimics the behaviour of AWS S3, Azure Blob Storage, and similar object stores.

Layout inside ``.mockmesh/``::

    .mockmesh/
    └── blob/
        ├── <bucket-or-container>/
        │   ├── <object-key>            # raw file content
        │   ├── <prefix>/<object-key>   # supports key hierarchies
        │   └── …
        └── …

Metadata (content-type, size, e-tag, custom headers) is persisted as a
sidecar JSON file alongside each object::

    .mockmesh/blob/<bucket>/<key>.mockmesh-meta.json

Design notes
------------
* Pure standard-library – no extra dependencies.
* Key hierarchies (``"images/2024/photo.jpg"``) are mapped directly to
  subdirectory paths, matching how most SDKs treat object keys.
* E-tags are derived from the file's SHA-256 so they change when content
  changes, matching real S3 behaviour.
* A ``stream_read`` generator is provided for interceptors that need to
  return streaming responses (e.g. ``GetObject`` body).
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Generator, List, Optional

from mockmesh.core.logger import get_logger
from mockmesh.storage.base import BaseStorage

_log = get_logger("storage.blob")
_META_SUFFIX = ".mockmesh-meta.json"


def _etag(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:32]


def _now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


class BlobStorage(BaseStorage):
    """Local filesystem blob / object storage backend.

    Args:
        root: ``.mockmesh/`` workspace root.
    """

    backend_type = "blob"

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self._blob_root = root / "blob"

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        self._blob_root.mkdir(parents=True, exist_ok=True)
        self._ready = True
        _log.info("BlobStorage ready", extra={"mm_dir": str(self._blob_root)})

    # ------------------------------------------------------------------
    # Path helpers
    # ------------------------------------------------------------------

    def _object_path(self, bucket: str, key: str) -> Path:
        """Resolve the local path for *bucket*/*key*."""
        # Normalise key: remove leading slashes, allow sub-paths
        safe_key = key.lstrip("/")
        return self._blob_root / bucket / safe_key

    def _meta_path(self, obj_path: Path) -> Path:
        return obj_path.parent / (obj_path.name + _META_SUFFIX)

    # ------------------------------------------------------------------
    # Core blob operations
    # ------------------------------------------------------------------

    def put_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Store *data* as an object at *bucket*/*key*.

        Args:
            bucket:       Bucket / container name.
            key:          Object key (may contain ``/`` for hierarchy).
            data:         Raw bytes to store.
            content_type: MIME type.
            metadata:     Optional user-defined string metadata.

        Returns:
            Dict with ``ETag``, ``size``, ``key``, ``bucket``.
        """
        obj_path = self._object_path(bucket, key)
        obj_path.parent.mkdir(parents=True, exist_ok=True)
        obj_path.write_bytes(data)

        tag = _etag(data)
        meta: Dict[str, Any] = {
            "bucket":       bucket,
            "key":          key,
            "size":         len(data),
            "content_type": content_type,
            "etag":         tag,
            "last_modified": _now(),
            "metadata":     metadata or {},
        }
        self._meta_path(obj_path).write_text(json.dumps(meta, indent=2), encoding="utf-8")
        _log.info("Blob put_object", extra={"mm_bucket": bucket, "mm_key": key, "mm_size": len(data)})
        return {"ETag": f'"{tag}"', "size": len(data), "key": key, "bucket": bucket}

    def get_object(self, bucket: str, key: str) -> Optional[Dict[str, Any]]:
        """Retrieve an object from *bucket*/*key*.

        Returns:
            Dict with ``Body`` (bytes), ``ContentType``, ``ContentLength``,
            ``ETag``, ``LastModified``, ``Metadata`` — or ``None`` if not found.
        """
        obj_path = self._object_path(bucket, key)
        if not obj_path.exists() or obj_path.name.endswith(_META_SUFFIX):
            return None
        data = obj_path.read_bytes()
        meta = self._read_meta(obj_path)
        _log.info("Blob get_object", extra={"mm_bucket": bucket, "mm_key": key})
        return {
            "Body":          data,
            "ContentType":   meta.get("content_type", "application/octet-stream"),
            "ContentLength": len(data),
            "ETag":          f"\"{meta.get('etag', _etag(data))}\"",
            "LastModified":  meta.get("last_modified", _now()),
            "Metadata":      meta.get("metadata", {}),
        }

    def delete_object(self, bucket: str, key: str) -> bool:
        """Delete an object. Returns True if it existed."""
        obj_path = self._object_path(bucket, key)
        if not obj_path.exists():
            return False
        obj_path.unlink()
        meta_path = self._meta_path(obj_path)
        if meta_path.exists():
            meta_path.unlink()
        _log.info("Blob delete_object", extra={"mm_bucket": bucket, "mm_key": key})
        return True

    def list_objects(self, bucket: str, prefix: str = "") -> List[Dict[str, Any]]:
        """List objects in *bucket*, optionally filtered by *prefix*.

        Returns:
            List of dicts with ``Key``, ``Size``, ``ETag``, ``LastModified``.
        """
        bucket_dir = self._blob_root / bucket
        if not bucket_dir.exists():
            return []
        objects = []
        for path in bucket_dir.rglob("*"):
            if path.is_dir() or path.name.endswith(_META_SUFFIX):
                continue
            rel_key = str(path.relative_to(bucket_dir))
            if prefix and not rel_key.startswith(prefix):
                continue
            meta = self._read_meta(path)
            objects.append({
                "Key":          rel_key,
                "Size":         path.stat().st_size,
                "ETag":         f"\"{meta.get('etag', '')}\"",
                "LastModified": meta.get("last_modified", ""),
            })
        return objects

    def object_exists(self, bucket: str, key: str) -> bool:
        return self._object_path(bucket, key).exists()

    def stream_read(self, bucket: str, key: str, chunk_size: int = 8192) -> Generator[bytes, None, None]:
        """Yield chunks of the object body.

        Args:
            bucket:     Bucket name.
            key:        Object key.
            chunk_size: Read chunk size in bytes.

        Yields:
            Successive byte chunks.
        """
        obj_path = self._object_path(bucket, key)
        if not obj_path.exists():
            return
        with obj_path.open("rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                yield chunk

    # ------------------------------------------------------------------
    # Bucket management
    # ------------------------------------------------------------------

    def create_bucket(self, bucket: str) -> None:
        (self._blob_root / bucket).mkdir(parents=True, exist_ok=True)
        _log.info("Blob bucket created", extra={"mm_bucket": bucket})

    def delete_bucket(self, bucket: str, force: bool = False) -> bool:
        bucket_dir = self._blob_root / bucket
        if not bucket_dir.exists():
            return False
        if force:
            import shutil
            shutil.rmtree(str(bucket_dir))
        else:
            bucket_dir.rmdir()  # raises OSError if non-empty
        return True

    def list_buckets(self) -> List[str]:
        if not self._blob_root.exists():
            return []
        return [d.name for d in self._blob_root.iterdir() if d.is_dir()]

    # ------------------------------------------------------------------
    # BaseStorage CRUD bridge (allows StorageManager to treat all backends uniformly)
    # ------------------------------------------------------------------

    def put(self, collection: str, key: str, value: Dict[str, Any]) -> None:
        """Bridge: store *value* as a JSON blob in *collection* bucket."""
        data = json.dumps(value).encode("utf-8")
        self.put_object(collection, key, data, content_type="application/json")

    def get(self, collection: str, key: str) -> Optional[Dict[str, Any]]:
        """Bridge: retrieve and JSON-decode a blob."""
        result = self.get_object(collection, key)
        if result is None:
            return None
        try:
            return json.loads(result["Body"])
        except (json.JSONDecodeError, KeyError):
            return {"raw": result["Body"].decode("latin-1")}

    def delete(self, collection: str, key: str) -> bool:
        return self.delete_object(collection, key)

    def list(self, collection: str, prefix: str = "") -> List[Dict[str, Any]]:
        return [
            {"key": o["Key"], "value": o}
            for o in self.list_objects(collection, prefix=prefix)
        ]

    def query(self, collection: str, **filters: Any) -> List[Dict[str, Any]]:
        """Query by object metadata fields (ETag, Size, LastModified)."""
        all_objs = self.list(collection)
        if not filters:
            return all_objs
        return [
            o for o in all_objs
            if all(o["value"].get(k) == v for k, v in filters.items())
        ]

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _read_meta(self, obj_path: Path) -> Dict[str, Any]:
        meta_path = self._meta_path(obj_path)
        if not meta_path.exists():
            return {}
        try:
            return json.loads(meta_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return {}
