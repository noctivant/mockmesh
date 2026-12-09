from __future__ import annotations

import datetime
import uuid
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager


_EPOCH = "1970-01-01T00:00:00.000000Z"


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _topic_key(project: str, sub_meta: Optional[dict], sub_name: str) -> str:
    """Storage key of the topic a subscription reads (same-name topic if unknown)."""
    topic = (sub_meta or {}).get("topic", "")
    name = topic.rsplit("/", 1)[-1] if topic else sub_name
    return f"pubsub_topic_{project}_{name}"


def handle_pubsub(
    sm: "StorageManager",
    project: str,
    resource: str,
    operation: str,
    body: dict,
    tpl: dict,
) -> Optional[dict]:
    # ── Topics ────────────────────────────────────────────────────────
    if resource == "topics":
        topic_name = body.get("_name", "mock-topic")
        q_key      = f"pubsub_topic_{project}_{topic_name}"

        if operation == "create":
            sm.nosql.put(q_key, "meta",
                         {"name": f"projects/{project}/topics/{topic_name}"})
            resp = dict(tpl.get("topics_create", {}))
            resp["name"] = f"projects/{project}/topics/{topic_name}"
            return resp

        if operation == "get":
            resp = dict(tpl.get("topics_get", {}))
            resp["name"] = f"projects/{project}/topics/{topic_name}"
            return resp

        if operation == "delete":
            return {}

        if operation == "publish":
            msg_ids = []
            for msg in body.get("messages", []):
                mid = str(uuid.uuid4())
                sm.nosql.put(q_key, mid, {
                    "MessageId":   mid,
                    "data":        msg.get("data", ""),
                    "attributes":  msg.get("attributes", {}),
                    "publishTime": _now(),
                    "status":      "queued",
                })
                msg_ids.append(mid)
            resp = dict(tpl.get("topics_publish", {}))
            resp["messageIds"] = msg_ids
            return resp

        if operation == "list":
            return dict(tpl.get("topics_list", {"topics": []}))

    # ── Subscriptions ─────────────────────────────────────────────────
    if resource == "subscriptions":
        sub_name = body.get("_name", "mock-sub")
        topic    = body.get("topic", "")
        q_key    = f"pubsub_sub_{project}_{sub_name}"

        if operation == "create":
            sm.nosql.put(q_key, "meta", {
                "name":  f"projects/{project}/subscriptions/{sub_name}",
                "topic": topic,
            })
            resp = dict(tpl.get("subscriptions_create", {}))
            resp["name"]  = f"projects/{project}/subscriptions/{sub_name}"
            resp["topic"] = topic
            return resp

        if operation == "get":
            resp = dict(tpl.get("subscriptions_get", {}))
            resp["name"] = f"projects/{project}/subscriptions/{sub_name}"
            return resp

        if operation == "delete":
            return {}

        if operation == "pull":
            # Each subscription gets every message of its topic once (fan-out), until it is
            # acknowledged; a nack (modifyAckDeadline to 0) makes it deliverable again.
            # Messages published before the subscription existed are delivered too.
            topic_key = _topic_key(project, sm.nosql.get(q_key, "meta"), sub_name)
            seen      = {r["key"] for r in sm.nosql.list(q_key) if r["key"] != "meta"}
            received  = []
            for rec in sm.nosql.list(topic_key):
                if len(received) >= int(body.get("maxMessages") or 1):
                    break
                msg = rec["value"]
                if rec["key"] == "meta" or rec["key"] in seen or not isinstance(msg, dict):
                    continue
                attempt = int(msg.get("_attempts", {}).get(sub_name, 0)) + 1
                ack_id  = str(uuid.uuid4())
                sm.nosql.put(q_key, rec["key"], {"ackId": ack_id, "state": "outstanding", "attempt": attempt})
                received.append({
                    "ackId":   ack_id,
                    "message": {
                        "messageId":   rec["key"],
                        "data":        msg.get("data", ""),
                        "attributes":  msg.get("attributes", {}),
                        "publishTime": msg.get("publishTime", _EPOCH),
                    },
                    "deliveryAttempt": attempt,
                })
            resp = dict(tpl.get("subscriptions_pull", {"receivedMessages": []}))
            resp["receivedMessages"] = received
            return resp

        if operation == "acknowledge":
            ack_ids = set(body.get("ackIds") or [])
            for rec in sm.nosql.list(q_key):
                if rec["key"] != "meta" and rec["value"].get("ackId") in ack_ids:
                    sm.nosql.put(q_key, rec["key"], {**rec["value"], "state": "acked"})
            return {}

        if operation == "modifyAckDeadline":
            if int(body.get("ackDeadlineSeconds") or 0) == 0:  # nack → redeliver
                ack_ids = set(body.get("ackIds") or [])
                topic_key = _topic_key(project, sm.nosql.get(q_key, "meta"), sub_name)
                for rec in sm.nosql.list(q_key):
                    state = rec["value"]
                    if rec["key"] == "meta" or state.get("ackId") not in ack_ids or state.get("state") != "outstanding":
                        continue
                    sm.nosql.delete(q_key, rec["key"])
                    msg = sm.nosql.get(topic_key, rec["key"])
                    if msg is not None:
                        attempts = {**msg.get("_attempts", {}), sub_name: state.get("attempt", 1)}
                        sm.nosql.put(topic_key, rec["key"], {**msg, "_attempts": attempts})
            return {}

        if operation == "list":
            return dict(tpl.get("subscriptions_list", {"subscriptions": []}))

    return None
