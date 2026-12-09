"""Cloud Storage (JSON API) emulator.

Covers what ``google-cloud-storage`` and plain REST clients send:

* uploads – ``uploadType=media``, ``multipart`` (``upload_from_string`` and small
  files) and ``resumable`` (large or unsized files, chunked ``PUT`` with
  ``Content-Range``; the client verifies the returned ``crc32c`` / ``md5Hash``);
* downloads – ``alt=media`` with ``X-Goog-Hash`` checksums and ``Range`` support;
* object metadata, listing (``prefix`` / ``delimiter``), delete, and
  ``copyTo`` / ``rewriteTo`` / ``compose``;
* buckets (insert / get / delete; listing returns the defaults).

Objects live in the workspace blob store (``blob/gcp/gcs-<bucket>/``).
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
import threading
import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple, Union
from urllib.parse import parse_qs, quote, urlsplit

from mockmesh.core.call import Headers, Reply
from mockmesh.interceptors.gcp.secretmanager import crc32c as _crc32c_py

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_RAW_KEY = "_raw_bytes"
_OCTET = "application/octet-stream"


# ---------------------------------------------------------------------------
# Checksums and the object resource
# ---------------------------------------------------------------------------

def crc32c(data: bytes) -> int:
    try:
        import google_crc32c  # type: ignore  # installed with google-cloud-storage; much faster

        return int(google_crc32c.value(bytes(data)))
    except ImportError:
        return _crc32c_py(bytes(data))


def checksums(data: bytes) -> Dict[str, str]:
    """``md5Hash`` and ``crc32c`` exactly as Cloud Storage reports them (base64, big-endian CRC)."""
    return {
        "md5Hash": base64.b64encode(hashlib.md5(data).digest()).decode(),  # noqa: S324 – a checksum, not security
        "crc32c": base64.b64encode(crc32c(data).to_bytes(4, "big")).decode(),
    }


def _generation(last_modified: Any) -> str:
    try:
        return str(int(datetime.fromisoformat(str(last_modified)).timestamp() * 1_000_000))
    except (TypeError, ValueError):
        return "1"


def _rfc3339(last_modified: Any) -> str:
    try:
        stamp = datetime.fromisoformat(str(last_modified))
    except (TypeError, ValueError):
        return "1970-01-01T00:00:00.000Z"
    return stamp.strftime("%Y-%m-%dT%H:%M:%S.") + f"{stamp.microsecond // 1000:03d}Z"


def object_resource(bucket: str, name: str, obj: Dict[str, Any], base: Optional[dict] = None,
                    host: str = "storage.googleapis.com") -> dict:
    """The ``storage#object`` resource for a stored object (``obj`` from the blob store)."""
    generation = _generation(obj.get("LastModified"))
    stamp = _rfc3339(obj.get("LastModified"))
    encoded = quote(name, safe="")
    etag = str(obj.get("ETag", "")).strip('"') or "mock-etag"
    resource = dict(base or {})
    resource.update({
        "kind": "storage#object",
        "id": f"{bucket}/{name}/{generation}",
        "selfLink": f"https://www.googleapis.com/storage/v1/b/{bucket}/o/{encoded}",
        "mediaLink": f"https://{host}/download/storage/v1/b/{bucket}/o/{encoded}?generation={generation}&alt=media",
        "name": name,
        "bucket": bucket,
        "generation": generation,
        "metageneration": "1",
        "contentType": obj.get("ContentType") or _OCTET,
        "storageClass": "STANDARD",
        "size": str(obj.get("ContentLength", obj.get("Size", 0))),
        "etag": etag,
        "timeCreated": stamp,
        "updated": stamp,
        "timeStorageClassUpdated": stamp,
    })
    body = obj.get("Body")
    if isinstance(body, (bytes, bytearray)):
        resource.update(checksums(bytes(body)))
    elif re.fullmatch(r"[0-9a-f]{32}", etag):  # listings: the etag is the MD5
        resource["md5Hash"] = base64.b64encode(bytes.fromhex(etag)).decode()
    if obj.get("Metadata"):
        resource["metadata"] = dict(obj["Metadata"])
    return resource


def _json(status: int, body: Any, headers: Optional[dict] = None) -> Reply:
    return Reply(status, {"Content-Type": "application/json; charset=UTF-8", **(headers or {})}, body)


def _error(status: int, message: str, reason: str = "invalid") -> Reply:
    return _json(status, {"error": {"code": status, "message": message,
                                    "errors": [{"message": message, "domain": "global", "reason": reason}]}})


# ---------------------------------------------------------------------------
# Uploads
# ---------------------------------------------------------------------------

class UploadSessions:
    """In-progress resumable uploads, keyed by ``upload_id``."""

    def __init__(self) -> None:
        self._sessions: Dict[str, dict] = {}
        self._lock = threading.Lock()

    def start(self, **session: Any) -> str:
        upload_id = uuid.uuid4().hex
        with self._lock:
            self._sessions[upload_id] = {**session, "data": bytearray()}
        return upload_id

    def get(self, upload_id: str) -> Optional[dict]:
        with self._lock:
            return self._sessions.get(upload_id)

    def finish(self, upload_id: str) -> None:
        with self._lock:
            self._sessions.pop(upload_id, None)

    def clear(self) -> None:
        with self._lock:
            self._sessions.clear()


def parse_multipart(body: bytes, content_type: str) -> Tuple[dict, bytes, str]:
    """``multipart/related`` upload body -> ``(metadata, media, media content type)``."""
    m = re.search(r'boundary="?([^";]+)"?', content_type or "")
    if not m:
        return {}, body, ""
    sections: List[Tuple[bytes, bytes]] = []
    for part in body.split(b"--" + m.group(1).encode())[1:]:
        if part.startswith(b"--"):
            break
        part = part[2:] if part.startswith(b"\r\n") else part
        part = part[:-2] if part.endswith(b"\r\n") else part
        head, _, content = part.partition(b"\r\n\r\n")
        sections.append((head, content))
    metadata: dict = {}
    if sections:
        try:
            metadata = json.loads(sections[0][1] or b"{}")
        except ValueError:
            metadata = {}
    media, media_type = b"", ""
    if len(sections) > 1:
        media = sections[1][1]
        for line in sections[1][0].decode("latin-1").splitlines():
            if line.lower().startswith("content-type:"):
                media_type = line.split(":", 1)[1].strip()
    return metadata if isinstance(metadata, dict) else {}, media, media_type


def _content_range(value: str) -> Tuple[Optional[int], Optional[int]]:
    """``bytes 0-99/*`` -> ``(0, None)``; ``bytes 100-199/200`` -> ``(100, 200)``; ``bytes */200`` -> ``(None, 200)``."""
    m = re.match(r"bytes\s+(?:(\d+)-\d+|\*)/(\d+|\*)", value or "")
    if not m:
        return None, None
    start = int(m.group(1)) if m.group(1) is not None else None
    total = int(m.group(2)) if m.group(2) != "*" else None
    return start, total


def _store(sm: "StorageManager", bucket: str, name: str, data: bytes, content_type: str,
           metadata: Optional[dict], tpl: dict, host: str) -> Reply:
    sm.gcs_put(bucket, name, data, content_type or _OCTET, metadata=metadata or None)
    obj = sm.gcs_get(bucket, name) or {"Body": data, "ContentType": content_type, "ContentLength": len(data)}
    return _json(200, object_resource(bucket, name, obj, tpl.get("insert"), host))


def handle_gcs_upload(sm: "StorageManager", uploads: UploadSessions, bucket: str, method: str, url: str,
                      headers: Headers, body: bytes, tpl: dict) -> Reply:
    """``/upload/storage/v1/b/<bucket>/o`` – media, multipart and resumable uploads."""
    parts = urlsplit(url)
    query = {k: v[0] for k, v in parse_qs(parts.query).items()}
    host = parts.netloc or "storage.googleapis.com"
    upload_id = query.get("upload_id")

    if upload_id:
        session = uploads.get(upload_id)
        if session is None:
            return _error(404, "No such upload session.", "notFound")
        if method == "DELETE":
            uploads.finish(upload_id)
            return Reply(499, {}, b"")
        data: bytearray = session["data"]
        start, total = _content_range(headers.get("Content-Range", ""))
        if body:
            offset = start if start is not None else len(data)
            del data[offset:]
            data.extend(body)
        if total is None and "Content-Range" not in headers:
            total = len(data)  # a single PUT carrying the whole object
        if total is not None and len(data) >= total:
            uploads.finish(upload_id)
            return _store(sm, bucket, session["name"], bytes(data), session["content_type"],
                          session["metadata"], tpl, host)
        return Reply(308, {"Range": f"bytes=0-{len(data) - 1}"} if data else {}, b"")

    upload_type = query.get("uploadType", "media")
    if upload_type == "resumable":
        try:
            metadata = json.loads(body) if body else {}
        except ValueError:
            metadata = {}
        name = metadata.get("name") or query.get("name", "")
        if not name:
            return _error(400, "Required parameter: name", "required")
        upload_id = uploads.start(
            name=name,
            content_type=metadata.get("contentType") or headers.get("X-Upload-Content-Type") or _OCTET,
            metadata=metadata.get("metadata") or {},
        )
        location = (f"https://{host}/upload/storage/v1/b/{quote(bucket, safe='')}/o"
                    f"?uploadType=resumable&upload_id={upload_id}")
        return Reply(200, {"Location": location, "X-GUploader-UploadID": upload_id, "Content-Length": "0"}, b"")

    if upload_type == "multipart":
        metadata, data_bytes, media_type = parse_multipart(body, headers.get("Content-Type", ""))
        content_type = metadata.get("contentType") or media_type
    else:  # media
        metadata, data_bytes = {}, body
        content_type = headers.get("Content-Type", "")
    name = metadata.get("name") or query.get("name", "")
    if not name:
        return _error(400, "Required parameter: name", "required")
    return _store(sm, bucket, name, data_bytes, content_type, metadata.get("metadata"), tpl, host)


# ---------------------------------------------------------------------------
# Objects
# ---------------------------------------------------------------------------

def _apply_range(data: bytes, header: str) -> Tuple[bytes, Optional[str]]:
    m = re.match(r"bytes=(\d*)-(\d*)$", (header or "").strip())
    if not m or not data or (not m.group(1) and not m.group(2)):
        return data, None
    size = len(data)
    if m.group(1):
        start = int(m.group(1))
        end = min(int(m.group(2)), size - 1) if m.group(2) else size - 1
    else:  # suffix range: the last N bytes
        start, end = max(size - int(m.group(2)), 0), size - 1
    if start > end or start >= size:
        return data, None
    return data[start:end + 1], f"bytes {start}-{end}/{size}"


def _download(obj: Dict[str, Any], headers: Headers) -> Reply:
    data = bytes(obj["Body"])
    sums = checksums(data)
    out = {
        "Content-Type": obj.get("ContentType") or _OCTET,
        "X-Goog-Hash": f"crc32c={sums['crc32c']},md5={sums['md5Hash']}",
        "X-Goog-Generation": _generation(obj.get("LastModified")),
        "X-Goog-Metageneration": "1",
        "X-Goog-Stored-Content-Length": str(len(data)),
        "X-Goog-Stored-Content-Encoding": "identity",
        "X-Goog-Storage-Class": "STANDARD",
        "ETag": str(obj.get("ETag", "")),
    }
    part, content_range = _apply_range(data, headers.get("Range", ""))
    if content_range:
        return Reply(206, {**out, "Content-Range": content_range}, part)
    return Reply(200, out, data)


def _list(sm: "StorageManager", bucket: str, url: str, tpl: dict) -> dict:
    query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
    prefix, delimiter = query.get("prefix", ""), query.get("delimiter", "")
    items, prefixes = [], []
    for o in sorted(sm.gcs_list(bucket, prefix), key=lambda o: o.get("Key", o.get("key", ""))):
        name = o.get("Key", o.get("key", "?"))
        if delimiter:
            rest = name[len(prefix):]
            if delimiter in rest:
                folder = prefix + rest.split(delimiter, 1)[0] + delimiter
                if folder not in prefixes:
                    prefixes.append(folder)
                continue
        items.append(object_resource(bucket, name, {
            "ContentLength": o.get("Size", 0), "ETag": o.get("ETag", ""),
            "LastModified": o.get("LastModified"), "ContentType": o.get("ContentType"),
        }))
    result = dict(tpl.get("list", {"kind": "storage#objects"}))
    result.pop("nextPageToken", None)
    result["kind"] = "storage#objects"
    result["items"] = items
    if prefixes:
        result["prefixes"] = prefixes
    return result


def _copy(sm: "StorageManager", bucket: str, name: str, copy: dict, body: Any, tpl: dict) -> Union[Reply, dict]:
    if copy["op"] == "compose":
        sources = body.get("sourceObjects", []) if isinstance(body, dict) else []
        data = b""
        for src in sources:
            obj = sm.gcs_get(bucket, src.get("name", ""))
            if obj is None:
                return _error(404, f"Object {src.get('name')} not found.", "notFound")
            data += bytes(obj["Body"])
        dest = body.get("destination", {}) if isinstance(body, dict) else {}
        sm.gcs_put(bucket, name, data, dest.get("contentType") or _OCTET, metadata=dest.get("metadata") or None)
        return object_resource(bucket, name, sm.gcs_get(bucket, name) or {}, tpl.get("insert"))

    src = sm.gcs_get(bucket, name)
    if src is None:
        return _error(404, f"No such object: {bucket}/{name}", "notFound")
    overrides = body if isinstance(body, dict) else {}
    sm.gcs_put(copy["bucket"], copy["name"], bytes(src["Body"]),
               overrides.get("contentType") or src.get("ContentType") or _OCTET,
               metadata=overrides.get("metadata") or src.get("Metadata") or None)
    resource = object_resource(copy["bucket"], copy["name"], sm.gcs_get(copy["bucket"], copy["name"]) or {},
                               tpl.get("insert"))
    if copy["op"] == "copy":
        return resource
    size = resource["size"]
    return {"kind": "storage#rewriteResponse", "totalBytesRewritten": size, "objectSize": size,
            "done": True, "resource": resource}


def not_found(bucket: str, name: str) -> Reply:
    """GCS's 404 for a missing object (``NotFound`` in google-cloud-storage, ``blob.exists() is False``)."""
    message = f"No such object: {bucket}/{name}"
    return Reply(404, {"Content-Type": "application/json"},
                 {"error": {"code": 404, "message": message,
                            "errors": [{"message": message, "domain": "global", "reason": "notFound"}]}})


def handle_gcs(
    sm: "StorageManager",
    bucket: str,
    object_name: str,
    method: str,
    body: bytes,
    tpl: dict,
    url: str = "",
    headers: Optional[Headers] = None,
    copy: Optional[dict] = None,
    strict: bool = False,
) -> Optional[Union[dict, Reply]]:
    """Object operations on ``/storage/v1/b/<bucket>/o[/<name>]`` (and ``/download/…``).

    A missing object gives ``None`` (the caller answers leniently), or a 404 when ``strict``.
    """
    headers = headers if headers is not None else Headers()
    if copy is not None and method == "POST":
        try:
            payload = json.loads(body) if body else {}
        except ValueError:
            payload = {}
        result = _copy(sm, bucket, object_name, copy, payload, tpl)
        return not_found(bucket, object_name) if result is None and strict else result

    if method in ("PUT", "POST") and object_name:
        sm.gcs_put(bucket, object_name, body, headers.get("Content-Type") or _OCTET)
        return object_resource(bucket, object_name, sm.gcs_get(bucket, object_name) or {}, tpl.get("insert"))

    if method == "GET" and object_name:
        obj = sm.gcs_get(bucket, object_name)
        if obj is None:
            return not_found(bucket, object_name) if strict else None
        if "alt=media" in url:
            return _download(obj, headers)
        return object_resource(bucket, object_name, obj, tpl.get("get"))

    if method == "GET" and not object_name:
        return _list(sm, bucket, url, tpl)

    if method == "DELETE" and object_name:
        if not sm.gcs_delete(bucket, object_name) and strict:
            return not_found(bucket, object_name)
        return {}

    return None


def handle_gcs_bucket(
    sm: "StorageManager",
    bucket: str,
    method: str,
    tpl: dict,
) -> Optional[dict]:
    if method in ("POST", "PUT"):
        resp = dict(tpl.get("buckets_insert", {}))
        resp.update({"name": bucket, "id": bucket})
        return resp

    if method == "GET":
        resp = dict(tpl.get("buckets_get", {}))
        resp["name"] = bucket
        return resp

    if method == "DELETE":
        return {}

    return dict(tpl.get("buckets_list", {"kind": "storage#buckets", "items": []}))
