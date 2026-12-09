from __future__ import annotations

import hashlib
import re
import uuid
from typing import TYPE_CHECKING, Any, Dict, List, Optional
from urllib.parse import unquote

from mockmesh.interceptors.common import parse_request_body  # noqa: F401 – re-exported (read_body)
from mockmesh.storage.utils import utc_now

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

read_body = parse_request_body

_MPU_BUCKET = "mockmesh-multipart"


def _read_param_body(body: Any) -> bytes:
    if body is None:
        return b""
    if isinstance(body, (bytes, bytearray)):
        return bytes(body)
    if isinstance(body, str):
        return body.encode("utf-8")
    if hasattr(body, "read"):
        pos = body.tell() if hasattr(body, "tell") else None
        data = body.read()
        if pos is not None and hasattr(body, "seek"):
            try:
                body.seek(pos)
            except Exception:
                pass
        return data if isinstance(data, bytes) else str(data).encode("utf-8")
    return bytes(body)


def _parse_copy_source(src: Any) -> tuple[str, str]:
    if isinstance(src, dict):
        return src.get("Bucket", ""), src.get("Key", "")
    text = unquote(str(src or "")).lstrip("/").split("?versionId=")[0]
    bucket, _, key = text.partition("/")
    return bucket, key


def _apply_range(data: bytes, header: Optional[str]) -> tuple[bytes, Optional[str]]:
    m = re.fullmatch(r"bytes=(\d*)-(\d*)", (header or "").strip())
    if not m or (not m.group(1) and not m.group(2)):
        return data, None
    size = len(data)
    if m.group(1):
        start = int(m.group(1))
        end = min(int(m.group(2)), size - 1) if m.group(2) else size - 1
    else:  # suffix range: last N bytes
        start, end = max(size - int(m.group(2)), 0), size - 1
    return data[start:end + 1], f"bytes {start}-{end}/{size}"


def _object_response(obj: Dict[str, Any], body: Optional[bytes] = None) -> Dict[str, Any]:
    out = {
        "ContentType": obj["ContentType"],
        "ContentLength": obj["ContentLength"] if body is None else len(body),
        "ETag": obj["ETag"],
        "LastModified": obj.get("LastModified") or utc_now(),
        "Metadata": obj.get("Metadata") or {},
        "AcceptRanges": "bytes",
    }
    if body is not None:
        out["Body"] = body
    return out


def _list(sm: "StorageManager", p: Dict[str, Any], v2: bool) -> Dict[str, Any]:
    bucket = p.get("Bucket", "")
    prefix = p.get("Prefix") or ""
    delimiter = p.get("Delimiter") or ""
    max_keys = int(p.get("MaxKeys") or 1000)
    after = (p.get("ContinuationToken") or p.get("StartAfter") or "") if v2 else (p.get("Marker") or "")

    contents: List[Dict[str, Any]] = []
    prefixes: List[str] = []
    truncated = False
    last = ""
    for obj in sm.s3_list(bucket, prefix):
        key = obj["Key"]
        if after and key <= after:
            continue
        if delimiter:
            rest = key[len(prefix):]
            if delimiter in rest:
                cp = prefix + rest.split(delimiter, 1)[0] + delimiter
                if cp not in prefixes:
                    if len(contents) + len(prefixes) >= max_keys:
                        truncated = True
                        break
                    prefixes.append(cp)
                    last = key
                continue
        if len(contents) + len(prefixes) >= max_keys:
            truncated = True
            break
        contents.append({"Key": key, "Size": obj["Size"], "ETag": obj["ETag"],
                         "LastModified": obj["LastModified"] or utc_now(), "StorageClass": "STANDARD"})
        last = key

    out: Dict[str, Any] = {
        "Name": bucket, "Prefix": prefix, "MaxKeys": max_keys,
        "IsTruncated": truncated, "Contents": contents,
    }
    if delimiter:
        out["Delimiter"] = delimiter
        out["CommonPrefixes"] = [{"Prefix": cp} for cp in prefixes]
    if v2:
        out["KeyCount"] = len(contents) + len(prefixes)
        if truncated:
            out["NextContinuationToken"] = last
    elif truncated:
        out["NextMarker"] = last
    return out


def handle_s3(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    from mockmesh.interceptors.aws.protocol import api_params

    p = params if params is not None else api_params(req)
    bucket, key = p.get("Bucket", ""), p.get("Key", "")

    if operation == "CreateBucket":
        sm.s3_create_bucket(bucket)
        return {"Location": f"/{bucket}"}

    if operation == "DeleteBucket":
        sm.s3_delete_bucket(bucket)
        return {}

    if operation == "HeadBucket":
        return {} if bucket in sm.s3_list_buckets() else None

    if operation == "ListBuckets":
        return {
            "Buckets": [{"Name": b, "CreationDate": "2024-01-01T00:00:00Z"} for b in sm.s3_list_buckets()],
            "Owner": {"DisplayName": "mock", "ID": "mock-id"},
        }

    if operation == "PutObject":
        body = _read_param_body(p.get("Body"))
        r = sm.s3_put(bucket, key, body, p.get("ContentType") or "application/octet-stream", p.get("Metadata"))
        return {"ETag": r["ETag"]}

    if operation in ("GetObject", "HeadObject"):
        obj = sm.s3_get(bucket, key)
        if obj is None:
            return None
        if operation == "HeadObject":
            return _object_response(obj)
        body, content_range = _apply_range(obj["Body"], p.get("Range"))
        out = _object_response(obj, body)
        if content_range:
            out["ContentRange"] = content_range
        return out

    if operation == "DeleteObject":
        sm.s3_delete(bucket, key)
        return {}

    if operation == "DeleteObjects":
        deleted = []
        for o in (p.get("Delete") or {}).get("Objects", []):
            sm.s3_delete(bucket, o.get("Key", ""))
            deleted.append({"Key": o.get("Key", "")})
        return {"Deleted": deleted, "Errors": []}

    if operation in ("ListObjectsV2", "ListObjects"):
        return _list(sm, p, v2=operation == "ListObjectsV2")

    if operation == "CopyObject":
        src_bucket, src_key = _parse_copy_source(p.get("CopySource"))
        src = sm.s3_get(src_bucket, src_key)
        if src is None:
            return None
        metadata = p.get("Metadata") if p.get("MetadataDirective") == "REPLACE" else src.get("Metadata")
        r = sm.s3_put(bucket, key, src["Body"], p.get("ContentType") or src["ContentType"], metadata)
        return {"CopyObjectResult": {"ETag": r["ETag"], "LastModified": utc_now()}}

    # -- multipart uploads (used by upload_file / upload_fileobj for large files)
    if operation == "CreateMultipartUpload":
        upload_id = uuid.uuid4().hex
        sm.nosql.put("s3_multipart", upload_id, {
            "Bucket": bucket, "Key": key, "ContentType": p.get("ContentType") or "application/octet-stream",
            "Metadata": p.get("Metadata") or {}, "Initiated": utc_now(),
        })
        return {"Bucket": bucket, "Key": key, "UploadId": upload_id}

    if operation == "UploadPart":
        data = _read_param_body(p.get("Body"))
        upload_id, part = p.get("UploadId", ""), int(p.get("PartNumber", 1))
        sm.blob.put_object(_MPU_BUCKET, f"{upload_id}/{part:05d}", data)
        return {"ETag": f'"{hashlib.md5(data).hexdigest()}"'}  # noqa: S324

    if operation == "CompleteMultipartUpload":
        upload_id = p.get("UploadId", "")
        meta = sm.nosql.get("s3_multipart", upload_id) or {}
        parts = sorted(int(x["PartNumber"]) for x in (p.get("MultipartUpload") or {}).get("Parts", []))
        data = b"".join(
            (sm.blob.get_object(_MPU_BUCKET, f"{upload_id}/{n:05d}") or {}).get("Body", b"") for n in parts
        )
        r = sm.s3_put(bucket, key, data, meta.get("ContentType", "application/octet-stream"), meta.get("Metadata"))
        _cleanup_upload(sm, upload_id)
        return {"Bucket": bucket, "Key": key, "ETag": r["ETag"],
                "Location": f"https://{bucket}.s3.amazonaws.com/{key}"}

    if operation == "AbortMultipartUpload":
        _cleanup_upload(sm, p.get("UploadId", ""))
        return {}

    return None


def _cleanup_upload(sm: "StorageManager", upload_id: str) -> None:
    for obj in sm.blob.list_objects(_MPU_BUCKET, f"{upload_id}/"):
        sm.blob.delete_object(_MPU_BUCKET, obj["Key"])
    sm.nosql.delete("s3_multipart", upload_id)
