from __future__ import annotations

import hashlib
import uuid
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from mockmesh.interceptors.aws.protocol import account_id, api_params, region_for

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_RECEIPT_PREFIX = "mock-receipt-"


def _md5(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()  # noqa: S324 – SQS uses MD5


def _queue_url(req: dict, name: str) -> str:
    return f"https://sqs.{region_for(req)}.amazonaws.com/{account_id()}/{name}"


def _queue_name(p: Dict[str, Any]) -> str:
    url = (p.get("QueueUrl") or "").rstrip("/")
    return url.rsplit("/", 1)[-1] if url else (p.get("QueueName") or "default")


def _message_id(receipt_handle: str) -> str:
    return receipt_handle[len(_RECEIPT_PREFIX):] if receipt_handle.startswith(_RECEIPT_PREFIX) else receipt_handle


def _send(sm: "StorageManager", q: str, body: Any, attributes: Optional[dict]) -> Dict[str, str]:
    mid = str(uuid.uuid4())
    text = body if isinstance(body, str) else str(body)
    sm.sqs_enqueue(q, mid, text, attributes)
    return {"MessageId": mid, "MD5OfMessageBody": _md5(text)}


def handle_sqs(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)
    q = _queue_name(p)

    if operation == "CreateQueue":
        name = p.get("QueueName", "default")
        entry = sm.sqs_create_queue(name, _queue_url(req, name), p.get("Attributes"))
        return {"QueueUrl": entry["QueueUrl"]}

    if operation == "GetQueueUrl":
        name = p.get("QueueName", q)
        entry = sm.sqs_get_queue(name)
        return {"QueueUrl": entry["QueueUrl"] if entry else _queue_url(req, name)}

    if operation == "DeleteQueue":
        sm.sqs_delete_queue(q)
        return {}

    if operation == "ListQueues":
        prefix = p.get("QueueNamePrefix") or ""
        urls = [
            (sm.sqs_get_queue(n) or {}).get("QueueUrl") or _queue_url(req, n)
            for n in sm.sqs_list_queues() if n.startswith(prefix)
        ]
        return {"QueueUrls": urls}

    if operation == "SendMessage":
        return _send(sm, q, p.get("MessageBody", ""), p.get("MessageAttributes"))

    if operation == "SendMessageBatch":
        successful = []
        for entry in p.get("Entries", []):
            sent = _send(sm, q, entry.get("MessageBody", ""), entry.get("MessageAttributes"))
            successful.append({"Id": entry.get("Id", sent["MessageId"]), **sent})
        return {"Successful": successful, "Failed": []}

    if operation == "ReceiveMessage":
        max_msgs = max(1, min(int(p.get("MaxNumberOfMessages") or 1), 10))
        messages: List[Dict[str, Any]] = []
        for _ in range(max_msgs):
            msg = sm.sqs_dequeue(q)
            if not msg:
                break
            out = {
                "MessageId": msg["MessageId"],
                "ReceiptHandle": _RECEIPT_PREFIX + msg["MessageId"],
                "Body": msg["Body"],
                "MD5OfBody": _md5(msg["Body"]),
                "Attributes": {
                    "SentTimestamp": "1700000000000",
                    "ApproximateReceiveCount": str(msg.get("ReceiveCount", 1)),
                    "ApproximateFirstReceiveTimestamp": "1700000000001",
                },
            }
            if msg.get("MessageAttributes"):
                out["MessageAttributes"] = msg["MessageAttributes"]
            messages.append(out)
        return {"Messages": messages}

    if operation == "DeleteMessage":
        sm.sqs_delete_message(q, _message_id(p.get("ReceiptHandle", "")))
        return {}

    if operation == "DeleteMessageBatch":
        successful = []
        for entry in p.get("Entries", []):
            sm.sqs_delete_message(q, _message_id(entry.get("ReceiptHandle", "")))
            successful.append({"Id": entry.get("Id", "")})
        return {"Successful": successful, "Failed": []}

    if operation == "ChangeMessageVisibility":
        if int(p.get("VisibilityTimeout") or 0) == 0:
            sm.sqs_requeue(q, _message_id(p.get("ReceiptHandle", "")))
        return {}

    if operation == "ChangeMessageVisibilityBatch":
        for entry in p.get("Entries", []):
            if int(entry.get("VisibilityTimeout") or 0) == 0:
                sm.sqs_requeue(q, _message_id(entry.get("ReceiptHandle", "")))
        return {"Successful": [{"Id": e.get("Id", "")} for e in p.get("Entries", [])], "Failed": []}

    if operation == "PurgeQueue":
        sm.sqs_purge(q)
        return {}

    if operation == "GetQueueAttributes":
        entry = sm.sqs_get_queue(q) or {}
        attrs = {
            **(entry.get("Attributes") or {}),
            "QueueArn": f"arn:aws:sqs:{region_for(req)}:{account_id()}:{q}",
            "ApproximateNumberOfMessages": str(sm.sqs_count(q, "queued")),
            "ApproximateNumberOfMessagesNotVisible": str(sm.sqs_count(q, "in-flight")),
            "ApproximateNumberOfMessagesDelayed": "0",
        }
        wanted = p.get("AttributeNames") or ["All"]
        if "All" not in wanted:
            attrs = {k: v for k, v in attrs.items() if k in wanted}
        return {"Attributes": attrs}

    if operation == "SetQueueAttributes":
        entry = sm.sqs_get_queue(q)
        if entry is not None:
            entry["Attributes"] = {**(entry.get("Attributes") or {}), **(p.get("Attributes") or {})}
            sm.nosql.put("sqs__queues", q, entry)
        return {}

    return None
