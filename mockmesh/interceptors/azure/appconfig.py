from __future__ import annotations

import fnmatch
import time
import uuid
from typing import TYPE_CHECKING, Optional
from urllib.parse import parse_qs, unquote, urlsplit

from mockmesh.interceptors.azure.utils import _JSON_HDR, _enc, _get_body, _safe_json
from mockmesh.interceptors.responses import FakeAzureResponse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_COL = "appconfig"


def _cfg_key(key: str, label: str = "") -> str:
    return key + "|" + (label or "")


def _iso(ts: float) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")


def _matches(value: str, filters: str) -> bool:
    """App Configuration filter: comma-separated values, ``*`` wildcard, ``\\0`` = no label."""
    if filters in ("", "*"):
        return True
    for f in filters.split(","):
        f = "" if f == "\0" else f
        if fnmatch.fnmatchcase(value, f.replace("[", "[[]")):
            return True
    return False


def _public(item: dict) -> dict:
    out = {k: v for k, v in item.items() if k != "last_modified"}
    out.setdefault("tags", {})
    out.setdefault("locked", False)
    out["label"] = item.get("label") or None
    lm = item.get("last_modified")
    out["last_modified"] = _iso(lm) if isinstance(lm, (int, float)) else lm
    return out


def _reply(status: int, item: dict) -> FakeAzureResponse:
    return FakeAzureResponse(status, {**_JSON_HDR, "ETag": f'"{item.get("etag", "")}"'}, _enc(_public(item)))


def handle_appconfig(
    sm: "StorageManager", parsed: dict, request: object,
    method: str, url: str, tpl: dict,
) -> Optional[FakeAzureResponse]:
    parts = urlsplit(url)
    query = {k: v[0] for k, v in parse_qs(parts.query, keep_blank_values=True).items()}
    label = "" if query.get("label") in (None, "\0") else query["label"]
    path = parts.path

    for prefix, lock in (("/locks/", True), ("/kv/", False)):
        if prefix not in path:
            continue
        key_name = unquote(path.split(prefix, 1)[1])
        k = _cfg_key(key_name, label)
        item = sm.nosql.get(_COL, k)
        if lock:
            if item is None:
                return _not_found(key_name)
            item["locked"] = method == "PUT"
            sm.nosql.put(_COL, k, item)
            return _reply(200, item)
        if method in ("GET", "HEAD"):
            return _reply(200, item) if item else _not_found(key_name)
        if method in ("PUT", "DELETE") and item and item.get("locked"):
            err = {"type": "https://azconfig.io/errors/key-locked",
                   "title": "Modifying key-value with read-only status is not allowed",
                   "name": key_name, "status": 409}
            return FakeAzureResponse(409, _JSON_HDR, _enc(err))
        if method == "PUT":
            body_data = _safe_json(_get_body(request))
            stored = {
                "key": key_name, "label": label,
                "value": body_data.get("value", ""),
                "content_type": body_data.get("content_type", ""),
                "tags": body_data.get("tags") or {},
                "locked": False, "etag": str(uuid.uuid4()), "last_modified": time.time(),
            }
            sm.nosql.put(_COL, k, stored)
            return _reply(200, stored)
        if method == "DELETE":
            if item is None:
                return FakeAzureResponse(204, {}, b"")
            sm.nosql.delete(_COL, k)
            return _reply(200, item)
        return None

    if path.rstrip("/").endswith("/kv") and method == "GET":
        key_filter, label_filter = query.get("key", "*"), query.get("label", "*")
        items = [_public(rec["value"]) for rec in sm.nosql.list(_COL)
                 if _matches(rec["value"].get("key", ""), key_filter)
                 and _matches(rec["value"].get("label") or "", label_filter)]
        items.sort(key=lambda i: (i["key"], i["label"] or ""))
        return FakeAzureResponse(200, {"Content-Type": "application/vnd.microsoft.appconfig.kvset+json"},
                                 _enc({"items": items}))

    return None


def _not_found(key: str) -> FakeAzureResponse:
    err = {"type": "https://azconfig.io/errors/key-not-found", "title": "Key-value not found",
           "name": key, "status": 404}
    return FakeAzureResponse(404, {"Content-Type": "application/problem+json"}, _enc(err))
