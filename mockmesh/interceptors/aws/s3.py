from __future__ import annotations

import base64
import re
from typing import TYPE_CHECKING, Optional
from urllib.parse import urlparse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager


def _decode_chunked(data: bytes) -> bytes:
    if not data:
        return data
    first_crlf = data.find(b"\r\n")
    if first_crlf <= 0 or first_crlf > 16:
        return data
    try:
        int(data[:first_crlf], 16)
    except ValueError:
        return data
    out, pos = bytearray(), 0
    while pos < len(data):
        crlf = data.find(b"\r\n", pos)
        if crlf < 0:
            break
        try:
            size = int(data[pos:crlf], 16)
        except ValueError:
            break
        if size == 0:
            break
        start = crlf + 2
        out.extend(data[start: start + size])
        pos = start + size + 2
    return bytes(out) if out else data


def read_body(req: dict) -> bytes:
    raw = req.get("body") if isinstance(req, dict) else req
    if raw is None:
        return b""
    if isinstance(raw, (bytes, bytearray)):
        return _decode_chunked(bytes(raw))
    if isinstance(raw, str):
        return raw.encode("utf-8")
    if callable(getattr(raw, "read", None)):
        try:
            data = raw.read()
            data = data if isinstance(data, bytes) else str(data).encode()
            return _decode_chunked(data)
        except Exception:
            return b""
    if hasattr(raw, "__iter__"):
        try:
            data = b"".join(
                c if isinstance(c, (bytes, bytearray)) else str(c).encode()
                for c in raw
            )
            return _decode_chunked(data)
        except Exception:
            return b""
    return b""


def _bucket_key(req: dict) -> tuple[str, str]:
    url = req.get("url", "")
    try:
        p = urlparse(url)
        host = p.hostname or ""
        m = re.match(r"^(.+?)\.s3(?:\.[^.]+)*\.amazonaws\.com$", host)
        if m:
            return m.group(1), p.path.lstrip("/")
        parts = p.path.lstrip("/").split("/", 1)
        return (parts[0] if parts else ""), (parts[1] if len(parts) > 1 else "")
    except Exception:
        return "", ""


def handle_s3(sm: "StorageManager", req: dict, operation: str) -> Optional[dict]:
    bucket, key = _bucket_key(req)

    if operation == "PutObject":
        body = read_body(req)
        ct   = (req.get("headers") or {}).get("Content-Type", "application/octet-stream")
        r    = sm.s3_put(bucket, key, body, ct)
        return {"ETag": r["ETag"]}

    if operation == "GetObject" and key:
        obj = sm.s3_get(bucket, key)
        if obj:
            return {
                "Body":          base64.b64encode(obj["Body"]).decode(),
                "ContentType":   obj["ContentType"],
                "ContentLength": obj["ContentLength"],
                "ETag":          obj["ETag"],
            }

    if operation == "DeleteObject":
        sm.s3_delete(bucket, key)
        return {}

    if operation in ("ListObjectsV2", "ListObjects"):
        prefix = req.get("params", {}).get("Prefix") or ""
        objs   = sm.s3_list(bucket, prefix)
        return {"Contents": objs, "KeyCount": len(objs), "IsTruncated": False}

    if operation == "ListBuckets":
        buckets = [
            {"Name": b, "CreationDate": "2024-01-01T00:00:00Z"}
            for b in sm.blob.list_buckets()
        ]
        return {"Buckets": buckets, "Owner": {"DisplayName": "mock", "ID": "mock-id"}}

    if operation == "HeadObject":
        obj = sm.s3_get(bucket, key)
        if obj:
            return {
                "ContentLength": obj["ContentLength"],
                "ContentType":   obj["ContentType"],
                "ETag":          obj["ETag"],
                "LastModified":  "2024-01-01T00:00:00Z",
            }

    if operation == "CopyObject":
        copy_src = (
            req.get("headers", {}).get("x-amz-copy-source", "")
            or req.get("params", {}).get("CopySource", "")
        )
        if isinstance(copy_src, dict):
            src_bucket = copy_src.get("Bucket", bucket)
            src_key    = copy_src.get("Key", "")
        else:
            parts      = copy_src.lstrip("/").split("/", 1)
            src_bucket = parts[0] if parts else bucket
            src_key    = parts[1] if len(parts) > 1 else ""
        src_obj = sm.s3_get(src_bucket, src_key)
        if src_obj:
            sm.s3_put(bucket, key, src_obj["Body"], src_obj["ContentType"])
        return {"CopyObjectResult": {"ETag": '"mock-copy-etag"'}}

    return None
