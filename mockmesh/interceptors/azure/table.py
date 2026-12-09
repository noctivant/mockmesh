from __future__ import annotations

import re
import uuid
from typing import TYPE_CHECKING, Optional
from urllib.parse import parse_qs, urlsplit

from mockmesh.interceptors.azure.odata import FilterError, compile_filter
from mockmesh.interceptors.azure.utils import _JSON_HDR, _enc, _get_body, _safe_json
from mockmesh.interceptors.responses import FakeAzureResponse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager


_ENTITY_RE = re.compile(
    r"\(PartitionKey='([^']*)',\s*RowKey='([^']*)'\)")
_TABLE_DEL_RE = re.compile(r"/Tables\('([^']*)'\)")


def _entity_key(pk: str, rk: str) -> str:
    return pk + "|" + rk


def handle_table(
    sm: "StorageManager", parsed: dict, request: object,
    method: str, url: str, tpl: dict,
) -> Optional[FakeAzureResponse]:
    body_data = _safe_json(_get_body(request))

    m_del_table = _TABLE_DEL_RE.search(url)
    if method == "DELETE" and m_del_table:
        tbl = m_del_table.group(1)
        sm.nosql.delete("aztbl__tables", tbl)
        return FakeAzureResponse(204, {}, b"")

    if url.rstrip("/").endswith("/Tables") or url.rstrip("/").endswith("/Tables()"):
        if method == "POST":
            tbl_name = body_data.get("TableName", "unknown")
            sm.nosql.put("aztbl__tables", tbl_name, {"TableName": tbl_name})
            return FakeAzureResponse(201, _JSON_HDR, _enc({"TableName": tbl_name}))
        if method == "GET":
            items = sm.nosql.list("aztbl__tables")
            return FakeAzureResponse(200, _JSON_HDR,
                                     _enc({"value": [r["value"] for r in items]}))

    m_ent = _ENTITY_RE.search(url)
    table_name = parsed.get("container", "")
    col = f"aztbl_{table_name}"

    if m_ent:
        pk, rk = m_ent.group(1), m_ent.group(2)
        key = _entity_key(pk, rk)

        if method == "GET":
            item = sm.nosql.get(col, key)
            if item:
                return FakeAzureResponse(200, _JSON_HDR, _enc(item))
            err = {"odata.error": {"code": "ResourceNotFound",
                                   "message": {"value": "The specified resource does not exist."}}}
            return FakeAzureResponse(404, _JSON_HDR, _enc(err))

        if method in ("PUT", "MERGE", "PATCH"):
            existing = sm.nosql.get(col, key) or {}
            if method == "PUT":
                entity = {**body_data, "PartitionKey": pk, "RowKey": rk}
            else:
                entity = {**existing, **body_data, "PartitionKey": pk, "RowKey": rk}
            sm.nosql.put(col, key, entity)
            return FakeAzureResponse(204, {}, b"")

        if method == "DELETE":
            sm.nosql.delete(col, key)
            return FakeAzureResponse(204, {}, b"")

    if method == "POST" and table_name:
        pk = body_data.get("PartitionKey", str(uuid.uuid4()))
        rk = body_data.get("RowKey", str(uuid.uuid4()))
        key = _entity_key(pk, rk)
        entity = {**body_data, "PartitionKey": pk, "RowKey": rk}
        sm.nosql.put(col, key, entity)
        return FakeAzureResponse(201, _JSON_HDR, _enc(entity))

    if method == "GET" and table_name:
        query = parse_qs(urlsplit(url).query)
        try:
            matches = compile_filter((query.get("$filter") or [""])[0])
        except FilterError as exc:
            err = {"odata.error": {"code": "InvalidInput", "message": {"lang": "en-US", "value": str(exc)}}}
            return FakeAzureResponse(400, _JSON_HDR, _enc(err))
        entities = [r["value"] for r in sm.nosql.list(col) if matches(r["value"])]
        select = [f.strip() for f in (query.get("$select") or [""])[0].split(",") if f.strip()]
        if select:
            keep = set(select) | {f"{f}@odata.type" for f in select}
            entities = [{k: v for k, v in e.items() if k in keep} for e in entities]
        return FakeAzureResponse(200, _JSON_HDR, _enc({"value": entities}))

    return None
