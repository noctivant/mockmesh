"""Azure Storage Queue emulator (REST/XML, as sent by ``azure-storage-queue``).

Queues: create, delete, metadata/properties, list. Messages: send (with
initial visibility timeout and TTL), receive (hides messages for the
visibility timeout, increments the dequeue count, issues a pop receipt),
peek, update, delete and clear. Sending to a queue that was never created
creates it (lenient, like the former fake client). Messages are stored in the
``azq_<queue>`` collection.
"""
from __future__ import annotations

import email.utils
import time
import uuid
import xml.etree.ElementTree as ET
from typing import TYPE_CHECKING, Any, Dict, List, Optional
from urllib.parse import parse_qs, urlsplit

from mockmesh.interceptors.azure.utils import _get_body
from mockmesh.interceptors.responses import FakeAzureResponse

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_XML = {"Content-Type": "application/xml"}
_QUEUES = "azq__queues"
_DEFAULT_TTL = 7 * 24 * 3600


def _http_date(ts: float) -> str:
    return email.utils.formatdate(ts, usegmt=True)


def _xml(root: ET.Element) -> bytes:
    return b'<?xml version="1.0" encoding="utf-8"?>' + ET.tostring(root)


def _sub(parent: ET.Element, tag: str, text: Any = None) -> ET.Element:
    el = ET.SubElement(parent, tag)
    if text is not None:
        el.text = str(text)
    return el


def _error(status: int, code: str, message: str) -> FakeAzureResponse:
    body = f'<?xml version="1.0" encoding="utf-8"?><Error><Code>{code}</Code><Message>{message}</Message></Error>'
    return FakeAzureResponse(status, {**_XML, "x-ms-error-code": code}, body.encode())


def _int(query: Dict[str, str], key: str, default: int) -> int:
    try:
        return int(query.get(key, default))
    except (TypeError, ValueError):
        return default


def _message_text(raw: bytes) -> Optional[str]:
    if not raw:
        return None
    try:
        el = ET.fromstring(raw).find("MessageText")
    except ET.ParseError:
        return raw.decode("utf-8", errors="replace")
    return (el.text or "") if el is not None else None


def _visible(sm: "StorageManager", queue: str, now: float) -> List[Dict[str, Any]]:
    records = [r["value"] for r in sm.nosql.list(f"azq_{queue}")]
    alive = [m for m in records if m.get("expiry_time", now + 1) > now]
    return sorted((m for m in alive if m.get("visible_at", 0) <= now), key=lambda m: m.get("insert_time", 0))


def _ensure_queue(sm: "StorageManager", queue: str) -> bool:
    """Create ``queue`` if needed; ``True`` if it was created."""
    if sm.nosql.get(_QUEUES, queue) is not None:
        return False
    sm.nosql.put(_QUEUES, queue, {"name": queue, "created": time.time(), "metadata": {}})
    return True


def handle_storage_queue(
    sm: "StorageManager", parsed: dict, request: object,
    method: str, url: str, tpl: dict,
) -> Optional[FakeAzureResponse]:
    parts = urlsplit(url)
    query = {k: v[0] for k, v in parse_qs(parts.query, keep_blank_values=True).items()}
    segments = [s for s in parts.path.split("/") if s]
    now = time.time()

    if not segments:
        if query.get("comp") == "list":
            return _list_queues(sm, url, query.get("prefix", ""))
        return FakeAzureResponse(200, _XML, b'<?xml version="1.0" encoding="utf-8"?><StorageServiceProperties/>')

    queue = segments[0]
    if len(segments) == 1:
        return _queue_operation(sm, queue, method, query, request)
    if segments[1] != "messages":
        return None
    _ensure_queue(sm, queue)
    col = f"azq_{queue}"

    if len(segments) == 2:
        if method == "POST":
            text = _message_text(_get_body(request)) or ""
            ttl = _int(query, "messagettl", _DEFAULT_TTL)
            msg = {
                "MessageId": str(uuid.uuid4()), "Body": text, "status": "queued",
                "insert_time": now, "expiry_time": now + (ttl if ttl > 0 else 10 ** 9),
                "visible_at": now + _int(query, "visibilitytimeout", 0),
                "pop_receipt": str(uuid.uuid4()), "dequeue_count": 0,
            }
            sm.nosql.put(col, msg["MessageId"], msg)
            return FakeAzureResponse(201, _XML, _xml(_messages_xml([msg], peek=False, text=False)))
        if method == "GET":
            count = max(1, min(32, _int(query, "numofmessages", 1)))
            batch = _visible(sm, queue, now)[:count]
            if query.get("peekonly", "").lower() == "true":
                return FakeAzureResponse(200, _XML, _xml(_messages_xml(batch, peek=True)))
            hide = _int(query, "visibilitytimeout", 30)
            for msg in batch:
                msg.update(dequeue_count=msg.get("dequeue_count", 0) + 1, pop_receipt=str(uuid.uuid4()),
                           visible_at=now + hide, status="invisible")
                sm.nosql.put(col, msg["MessageId"], msg)
            return FakeAzureResponse(200, _XML, _xml(_messages_xml(batch, peek=False)))
        if method == "DELETE":
            sm.nosql.drop(col)
            return FakeAzureResponse(204, {}, b"")
        return None

    msg_id = segments[2]
    msg = sm.nosql.get(col, msg_id)
    if msg is None:
        return _error(404, "MessageNotFound", "The specified message does not exist.")
    if method == "DELETE":
        sm.nosql.delete(col, msg_id)
        return FakeAzureResponse(204, {}, b"")
    if method == "PUT":
        text = _message_text(_get_body(request))
        if text is not None:
            msg["Body"] = text
        msg.update(pop_receipt=str(uuid.uuid4()), visible_at=now + _int(query, "visibilitytimeout", 0))
        msg["status"] = "queued" if msg["visible_at"] <= now else "invisible"
        sm.nosql.put(col, msg_id, msg)
        return FakeAzureResponse(204, {"x-ms-popreceipt": msg["pop_receipt"],
                                       "x-ms-time-next-visible": _http_date(msg["visible_at"])}, b"")
    return None


def _queue_operation(sm: "StorageManager", queue: str, method: str, query: Dict[str, str],
                     request: object) -> Optional[FakeAzureResponse]:
    comp = query.get("comp", "")
    if method == "PUT" and comp == "metadata":
        _ensure_queue(sm, queue)
        record = sm.nosql.get(_QUEUES, queue) or {}
        headers = dict(getattr(request, "headers", {}) or {})
        record["metadata"] = {k[10:]: v for k, v in headers.items() if k.lower().startswith("x-ms-meta-")}
        sm.nosql.put(_QUEUES, queue, record)
        return FakeAzureResponse(204, {}, b"")
    if method == "PUT":
        return FakeAzureResponse(201 if _ensure_queue(sm, queue) else 204, {}, b"")
    if method == "DELETE":
        sm.nosql.delete(_QUEUES, queue)
        sm.nosql.drop(f"azq_{queue}")
        return FakeAzureResponse(204, {}, b"")
    if method in ("GET", "HEAD"):
        record = sm.nosql.get(_QUEUES, queue)
        if record is None and not sm.nosql.list(f"azq_{queue}"):
            return _error(404, "QueueNotFound", "The specified queue does not exist.")
        count = len(_visible(sm, queue, time.time()))
        headers = {"x-ms-approximate-messages-count": str(count)}
        for key, value in ((record or {}).get("metadata") or {}).items():
            headers[f"x-ms-meta-{key}"] = value
        return FakeAzureResponse(200, headers, b"")
    return None


def _messages_xml(messages: List[Dict[str, Any]], peek: bool, text: bool = True) -> ET.Element:
    root = ET.Element("QueueMessagesList")
    for msg in messages:
        el = _sub(root, "QueueMessage")
        _sub(el, "MessageId", msg["MessageId"])
        _sub(el, "InsertionTime", _http_date(msg.get("insert_time", 0)))
        _sub(el, "ExpirationTime", _http_date(msg.get("expiry_time", 0)))
        if not peek:
            _sub(el, "PopReceipt", msg.get("pop_receipt", ""))
            _sub(el, "TimeNextVisible", _http_date(msg.get("visible_at", 0)))
        if text:
            _sub(el, "DequeueCount", msg.get("dequeue_count", 0))
            _sub(el, "MessageText", msg.get("Body", ""))
    return root


def _list_queues(sm: "StorageManager", url: str, prefix: str) -> FakeAzureResponse:
    parts = urlsplit(url)
    root = ET.Element("EnumerationResults", ServiceEndpoint=f"{parts.scheme}://{parts.netloc}/")
    if prefix:
        _sub(root, "Prefix", prefix)
    queues = _sub(root, "Queues")
    for record in sorted((r["value"] for r in sm.nosql.list(_QUEUES)), key=lambda r: r["name"]):
        if record["name"].startswith(prefix):
            _sub(_sub(queues, "Queue"), "Name", record["name"])
    _sub(root, "NextMarker")
    return FakeAzureResponse(200, _XML, _xml(root))
