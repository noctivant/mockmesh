"""Azure Blob Storage emulator (REST, as sent by ``azure-storage-blob``).

Supports containers (create/delete/properties/list), Put Blob, Put Block /
Put Block List (large and streamed uploads), ranged downloads, properties,
metadata, listing with prefix/delimiter, and delete. Objects live in
``<workspace>/blob/azure/az-<container>/<blob>``.
"""
from __future__ import annotations

import base64
import email.utils
import time
import xml.etree.ElementTree as ET
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlsplit

from mockmesh.core.call import is_strict
from mockmesh.interceptors.azure.utils import _get_body
from mockmesh.interceptors.responses import FakeAzureResponse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_XML = {"Content-Type": "application/xml"}
_staged_blocks: Dict[Tuple[str, str, str], bytes] = {}


def _http_date(ts: Optional[float] = None) -> str:
    return email.utils.formatdate(ts if ts is not None else time.time(), usegmt=True)


def _iso_to_http(value: Any) -> str:
    try:
        from datetime import datetime

        return _http_date(datetime.fromisoformat(str(value)).timestamp())
    except (TypeError, ValueError):
        return _http_date()


def _etag(obj: Dict[str, Any]) -> str:
    raw = str(obj.get("ETag", "")).strip('"') or "0x8D0000000000000"
    return f'"{raw}"'


def _error(status: int, code: str, message: str) -> FakeAzureResponse:
    body = (f'<?xml version="1.0" encoding="utf-8"?><Error><Code>{code}</Code>'
            f"<Message>{message}</Message></Error>")
    return FakeAzureResponse(status, {**_XML, "x-ms-error-code": code}, body.encode())


def _headers(request: Any) -> Dict[str, str]:
    return {str(k).lower(): str(v) for k, v in dict(getattr(request, "headers", {}) or {}).items()}


def _blob_headers(obj: Dict[str, Any]) -> Dict[str, str]:
    headers = {
        "Content-Type": obj.get("ContentType", "application/octet-stream"),
        "ETag": _etag(obj),
        "Last-Modified": _iso_to_http(obj.get("LastModified")),
        "x-ms-creation-time": _iso_to_http(obj.get("LastModified")),
        "x-ms-blob-type": "BlockBlob",
        "x-ms-lease-status": "unlocked",
        "x-ms-lease-state": "available",
        "x-ms-server-encrypted": "true",
        "Accept-Ranges": "bytes",
    }
    for key, value in (obj.get("Metadata") or {}).items():
        headers[f"x-ms-meta-{key}"] = str(value)
    return headers


def _parse_range(value: str, total: int) -> Optional[Tuple[int, int]]:
    if not value or not value.startswith("bytes="):
        return None
    start_s, _, end_s = value[6:].partition("-")
    start = int(start_s) if start_s else 0
    end = min(int(end_s), total - 1) if end_s else total - 1
    return start, end


def handle_blob(
    sm: "StorageManager", parsed: dict, request: object,
    method: str, url: str, tpl: dict,
) -> Optional[FakeAzureResponse]:
    container, blob_path = parsed["container"], unquote(parsed["path"])
    query = {k: v[0] for k, v in parse_qs(urlsplit(url).query, keep_blank_values=True).items()}
    comp, restype = query.get("comp", ""), query.get("restype", "")
    headers = _headers(request)

    if not container:
        if comp == "list":
            return _list_containers(sm, url)
        if comp == "properties" or restype == "service":
            return FakeAzureResponse(200, _XML, b'<?xml version="1.0" encoding="utf-8"?><StorageServiceProperties/>')
        return None

    if not blob_path:
        return _container(sm, container, method, comp, restype, query, url)

    if method == "PUT" and comp == "block":
        _staged_blocks[(container, blob_path, query.get("blockid", ""))] = _get_body(request)
        return FakeAzureResponse(201, {"x-ms-request-server-encrypted": "true"}, b"")

    if method == "PUT" and comp == "blocklist":
        ids = [el.text or "" for el in ET.fromstring(_get_body(request) or b"<BlockList/>")]
        data = b"".join(_staged_blocks.pop((container, blob_path, i), b"") for i in ids)
        return _put(sm, container, blob_path, data, headers, content_type_header="x-ms-blob-content-type")

    if method == "PUT" and comp == "metadata":
        obj = sm.az_blob_get(container, blob_path)
        if not obj:
            return _error(404, "BlobNotFound", "The specified blob does not exist.")
        meta = {k[10:]: v for k, v in headers.items() if k.startswith("x-ms-meta-")}
        stored = sm.az_blob_put(container, blob_path, obj["Body"], obj.get("ContentType", ""), meta)
        return FakeAzureResponse(200, {"ETag": stored.get("ETag", '"mock"'), "Last-Modified": _http_date()}, b"")

    if method == "PUT" and not comp:
        if headers.get("x-ms-copy-source"):
            src = urlsplit(headers["x-ms-copy-source"]).path.lstrip("/").split("/", 1)
            obj = sm.az_blob_get(src[0], unquote(src[1])) if len(src) == 2 else None
            if not obj:
                return _error(404, "CannotVerifyCopySource", "The specified blob does not exist.")
            stored = sm.az_blob_put(container, blob_path, obj["Body"], obj.get("ContentType", ""))
            return FakeAzureResponse(202, {"ETag": stored.get("ETag", '"mock"'), "Last-Modified": _http_date(),
                                           "x-ms-copy-id": "mock-copy-id", "x-ms-copy-status": "success"}, b"")
        return _put(sm, container, blob_path, _get_body(request), headers,
                    content_type_header="x-ms-blob-content-type")

    if method in ("GET", "HEAD") and not comp:
        obj = sm.az_blob_get(container, blob_path)
        if obj is None:
            if method == "HEAD" or is_strict():
                return _error(404, "BlobNotFound", "The specified blob does not exist.")
            obj = {"Body": b""}  # lenient: a missing blob downloads as empty content
        data = obj["Body"]
        out = _blob_headers(obj)
        rng = _parse_range(headers.get("x-ms-range") or headers.get("range", ""), len(data))
        if method == "HEAD":
            out["Content-Length"] = str(len(data))
            return FakeAzureResponse(200, out, b"")
        if rng is not None:
            if not data or rng[0] >= len(data):
                return _error(416, "InvalidRange", "The range specified is invalid for the current size of the resource.")
            start, end = rng
            out["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
            return FakeAzureResponse(206, out, data[start:end + 1])
        if data:
            out["Content-Range"] = f"bytes 0-{len(data) - 1}/{len(data)}"
        return FakeAzureResponse(200, out, data)

    if method == "DELETE":
        sm.az_blob_delete(container, blob_path)
        return FakeAzureResponse(tpl.get("DELETE", {}).get("status", 202), {}, b"")

    return None


def _put(sm: "StorageManager", container: str, blob_path: str, data: bytes, headers: Dict[str, str],
         content_type_header: str) -> FakeAzureResponse:
    content_type = headers.get(content_type_header) or "application/octet-stream"
    meta = {k[10:]: v for k, v in headers.items() if k.startswith("x-ms-meta-")}
    sm.az_container_create(container)
    stored = sm.az_blob_put(container, blob_path, data, content_type, meta)
    import hashlib

    md5 = base64.b64encode(hashlib.md5(data).digest()).decode()  # noqa: S324 – protocol checksum
    return FakeAzureResponse(201, {
        "ETag": stored.get("ETag", '"mock"'), "Last-Modified": _http_date(), "Content-MD5": md5,
        "x-ms-request-server-encrypted": "true", "x-ms-version-id": str(time.time_ns()),
    }, b"")


def _container(sm: "StorageManager", container: str, method: str, comp: str, restype: str,
               query: Dict[str, str], url: str) -> Optional[FakeAzureResponse]:
    props = {"ETag": '"0x8D0000000000001"', "Last-Modified": _http_date(),
             "x-ms-lease-status": "unlocked", "x-ms-lease-state": "available",
             "x-ms-has-immutability-policy": "false", "x-ms-has-legal-hold": "false"}
    if method == "PUT" and restype == "container" and not comp:
        if sm.az_container_exists(container):
            return _error(409, "ContainerAlreadyExists", "The specified container already exists.")
        sm.az_container_create(container)
        return FakeAzureResponse(201, props, b"")
    if method == "DELETE" and restype == "container":
        if not sm.az_container_delete(container):
            return _error(404, "ContainerNotFound", "The specified container does not exist.")
        return FakeAzureResponse(202, {}, b"")
    if method in ("GET", "HEAD") and comp == "list":
        return _list_blobs(sm, container, query, url)
    if method in ("GET", "HEAD") and restype == "container" and not comp:
        if not sm.az_container_exists(container):
            return _error(404, "ContainerNotFound", "The specified container does not exist.")
        return FakeAzureResponse(200, props, b"")
    if method == "PUT" and comp in ("metadata", "acl"):
        return FakeAzureResponse(200, props, b"")
    return None


def _account_endpoint(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}/"


def _sub(parent: ET.Element, tag: str, text: Any = None) -> ET.Element:
    el = ET.SubElement(parent, tag)
    if text is not None:
        el.text = str(text)
    return el


def _xml(root: ET.Element) -> bytes:
    return b'<?xml version="1.0" encoding="utf-8"?>' + ET.tostring(root)


def _list_blobs(sm: "StorageManager", container: str, query: Dict[str, str], url: str) -> FakeAzureResponse:
    prefix, delimiter = query.get("prefix", ""), query.get("delimiter", "")
    root = ET.Element("EnumerationResults", ServiceEndpoint=_account_endpoint(url), ContainerName=container)
    _sub(root, "Prefix", prefix)
    if delimiter:
        _sub(root, "Delimiter", delimiter)
    blobs = _sub(root, "Blobs")
    seen_prefixes: List[str] = []
    for obj in sm.az_blob_list(container, prefix):
        name = obj["Key"]
        if delimiter and delimiter in name[len(prefix):]:
            sub = name[: len(prefix) + name[len(prefix):].index(delimiter) + len(delimiter)]
            if sub not in seen_prefixes:
                seen_prefixes.append(sub)
                _sub(_sub(blobs, "BlobPrefix"), "Name", sub)
            continue
        blob = _sub(blobs, "Blob")
        _sub(blob, "Name", name)
        props = _sub(blob, "Properties")
        _sub(props, "Creation-Time", _iso_to_http(obj.get("LastModified")))
        _sub(props, "Last-Modified", _iso_to_http(obj.get("LastModified")))
        _sub(props, "Etag", _etag(obj).strip('"'))
        _sub(props, "Content-Length", obj.get("Size", 0))
        _sub(props, "Content-Type", obj.get("ContentType", "application/octet-stream"))
        _sub(props, "BlobType", "BlockBlob")
        _sub(props, "AccessTier", "Hot")
        _sub(props, "LeaseStatus", "unlocked")
        _sub(props, "LeaseState", "available")
        _sub(props, "ServerEncrypted", "true")
        _sub(blob, "Metadata")
    _sub(root, "NextMarker")
    return FakeAzureResponse(200, _XML, _xml(root))


def _list_containers(sm: "StorageManager", url: str) -> FakeAzureResponse:
    root = ET.Element("EnumerationResults", ServiceEndpoint=_account_endpoint(url))
    containers = _sub(root, "Containers")
    for name in sm.az_container_list():
        c = _sub(containers, "Container")
        _sub(c, "Name", name)
        props = _sub(c, "Properties")
        _sub(props, "Last-Modified", _http_date())
        _sub(props, "Etag", "0x8D0000000000001")
        _sub(props, "LeaseStatus", "unlocked")
        _sub(props, "LeaseState", "available")
    _sub(root, "NextMarker")
    return FakeAzureResponse(200, _XML, _xml(root))
