"""SNS, EventBridge and Kinesis: topics, subscriptions, rules, targets and streams.

* SNS ``Publish`` / ``PublishBatch`` deliver to every subscribed SQS queue whose
  filter policy matches (``FilterPolicyScope`` ``MessageAttributes`` or
  ``MessageBody``) – as the SNS JSON envelope, or the bare message with
  ``RawMessageDelivery``. Other protocols (HTTP, Lambda, email …) are accepted
  and recorded, not delivered.
* EventBridge ``PutEvents`` sends each event to the targets of every enabled
  rule on its bus whose event pattern matches – SQS queues, SNS topics and
  Kinesis streams (``Input`` / ``InputPath`` honoured). ``TestEventPattern`` uses
  the same matcher.
* Kinesis streams keep records per shard (``PartitionKey`` hashed onto
  ``ShardCount`` shards); shard iterators (``TRIM_HORIZON``, ``LATEST``,
  ``AT_`` / ``AFTER_SEQUENCE_NUMBER``, ``AT_TIMESTAMP``) read them in order.

Patterns support exact values, ``prefix``, ``suffix``, ``equals-ignore-case``,
``anything-but``, ``numeric``, ``exists`` and ``wildcard``.
"""
from __future__ import annotations

import base64
import fnmatch
import hashlib
import json
import operator
import uuid
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from mockmesh.core.call import is_strict
from mockmesh.core.errors import AwsServiceError
from mockmesh.interceptors.aws.protocol import account_id, api_params, region_for
from mockmesh.interceptors.aws.sqs import _send
from mockmesh.storage.utils import utc_now

if TYPE_CHECKING:
    from mockmesh.storage.manager import StorageManager

_TOPICS, _SUBSCRIPTIONS, _BUSES, _RULES = "sns__topics", "sns__subscriptions", "events__buses", "events__rules"
_STREAMS = "kinesis__streams"
_MISSING = object()


# -- event patterns / filter policies ---------------------------------------------

def _numeric(value: Any, conditions: list) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    ops = {"=": operator.eq, "<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}
    return all(ops[op](value, bound) for op, bound in zip(conditions[::2], conditions[1::2]))


_FILTERS = {
    "prefix": lambda v, a: isinstance(v, str) and v.startswith(a),
    "suffix": lambda v, a: isinstance(v, str) and v.endswith(a),
    "equals-ignore-case": lambda v, a: isinstance(v, str) and v.lower() == a.lower(),
    "anything-but": lambda v, a: v not in (a if isinstance(a, list) else [a]),
    "numeric": _numeric,
    "wildcard": lambda v, a: isinstance(v, str) and fnmatch.fnmatchcase(v, a),
}


def _value_matches(rule: Any, value: Any) -> bool:
    values = value if isinstance(value, list) else [value]
    if not isinstance(rule, dict):
        return value is not _MISSING and rule in values
    (name, arg), = rule.items()
    if name == "exists":
        return (value is not _MISSING) == bool(arg)
    if name not in _FILTERS:
        raise ValueError(f"MockMesh does not emulate the {name!r} pattern filter")
    return value is not _MISSING and any(_FILTERS[name](v, arg) for v in values)


def pattern_matches(pattern: Dict[str, Any], data: Any) -> bool:
    """An SNS filter policy / EventBridge event pattern against a (nested) dict."""
    for key, rule in pattern.items():
        if key == "$or":
            if not any(pattern_matches(sub, data) for sub in rule):
                return False
            continue
        value = data.get(key, _MISSING) if isinstance(data, dict) else _MISSING
        if isinstance(rule, dict):
            if not pattern_matches(rule, value):
                return False
        elif not any(_value_matches(r, value) for r in rule):
            return False
    return True


def _pattern(text: Any) -> Optional[dict]:
    return json.loads(text) if isinstance(text, str) and text else text or None


# -- SNS ---------------------------------------------------------------------------

def _topic_arn(req: dict, name: str) -> str:
    return f"arn:aws:sns:{region_for(req)}:{account_id()}:{name}"


def _topic(sm: "StorageManager", arn: str) -> Optional[dict]:
    topic = sm.nosql.get(_TOPICS, arn)
    if topic is None and is_strict():
        raise AwsServiceError("NotFoundException", "Topic does not exist", status=404)
    return topic


def _attribute_values(attributes: Optional[dict]) -> dict:
    """SNS message attributes as filter-policy values (numbers as numbers, ``String.Array`` as lists)."""
    out = {}
    for name, attr in (attributes or {}).items():
        kind, text = attr.get("DataType", "String"), attr.get("StringValue")
        out[name] = float(text) if kind == "Number" else json.loads(text) if kind == "String.Array" else text
    return out


def _deliver(sm: "StorageManager", sub: dict, message_id: str, entry: dict, topic_arn: str) -> None:
    attrs = sub.get("Attributes", {})
    policy = _pattern(attrs.get("FilterPolicy"))
    if policy:
        if attrs.get("FilterPolicyScope") == "MessageBody":
            try:
                data = json.loads(entry.get("Message", ""))
            except ValueError:
                return
        else:
            data = _attribute_values(entry.get("MessageAttributes"))
        if not pattern_matches(policy, data):
            return
    if sub["Protocol"] != "sqs":
        return
    queue = sub["Endpoint"].rsplit(":", 1)[-1]
    if attrs.get("RawMessageDelivery") == "true":
        _send(sm, queue, entry.get("Message", ""), entry.get("MessageAttributes"))
        return
    envelope = {
        "Type": "Notification", "MessageId": message_id, "TopicArn": topic_arn,
        **({"Subject": entry["Subject"]} if entry.get("Subject") else {}),
        "Message": entry.get("Message", ""), "Timestamp": utc_now(), "SignatureVersion": "1",
        "Signature": "bW9ja21lc2g=", "SigningCertURL": f"https://sns.{topic_arn.split(':')[3]}.amazonaws.com/mock.pem",
        "UnsubscribeURL": f"https://sns.amazonaws.com/?Action=Unsubscribe&SubscriptionArn={sub['SubscriptionArn']}",
    }
    if entry.get("MessageAttributes"):
        envelope["MessageAttributes"] = {
            name: {"Type": a.get("DataType", "String"), "Value": a.get("StringValue") or a.get("BinaryValue")}
            for name, a in entry["MessageAttributes"].items()}
    _send(sm, queue, json.dumps(envelope), None)


def publish(sm: "StorageManager", topic_arn: str, entry: dict) -> str:
    """Fan ``entry`` (``Message``, ``Subject``, ``MessageAttributes``) out to the topic's subscriptions."""
    message_id = str(uuid.uuid4())
    for sub in sm.nosql.list(_SUBSCRIPTIONS):
        if sub["value"]["TopicArn"] == topic_arn:
            _deliver(sm, sub["value"], message_id, entry, topic_arn)
    return message_id


def handle_sns(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)
    topic_arn = p.get("TopicArn") or p.get("TargetArn") or ""
    subscriptions = [r["value"] for r in sm.nosql.list(_SUBSCRIPTIONS)]

    if operation == "CreateTopic":
        arn = _topic_arn(req, p["Name"])
        if sm.nosql.get(_TOPICS, arn) is None:
            sm.nosql.put(_TOPICS, arn, {"TopicArn": arn, "Attributes": dict(p.get("Attributes") or {})})
        return {"TopicArn": arn}
    if operation == "DeleteTopic":
        sm.nosql.delete(_TOPICS, topic_arn)
        for sub in subscriptions:
            if sub["TopicArn"] == topic_arn:
                sm.nosql.delete(_SUBSCRIPTIONS, sub["SubscriptionArn"])
        return {}
    if operation == "ListTopics":
        return {"Topics": [{"TopicArn": r["key"]} for r in sm.nosql.list(_TOPICS)]}
    if operation == "GetTopicAttributes":
        topic = _topic(sm, topic_arn) or {"Attributes": {}}
        confirmed = sum(s["TopicArn"] == topic_arn for s in subscriptions)
        return {"Attributes": {"TopicArn": topic_arn, "Owner": account_id(),
                               "SubscriptionsConfirmed": str(confirmed), **topic["Attributes"]}}
    if operation == "SetTopicAttributes":
        topic = _topic(sm, topic_arn) or {"TopicArn": topic_arn, "Attributes": {}}
        topic["Attributes"][p["AttributeName"]] = p.get("AttributeValue", "")
        sm.nosql.put(_TOPICS, topic_arn, topic)
        return {}

    if operation == "Subscribe":
        _topic(sm, topic_arn)
        arn = f"{topic_arn}:{uuid.uuid4()}"
        sm.nosql.put(_SUBSCRIPTIONS, arn, {
            "SubscriptionArn": arn, "TopicArn": topic_arn, "Protocol": p.get("Protocol", "sqs"),
            "Endpoint": p.get("Endpoint", ""), "Owner": account_id(), "Attributes": dict(p.get("Attributes") or {})})
        return {"SubscriptionArn": arn}
    if operation == "Unsubscribe":
        sm.nosql.delete(_SUBSCRIPTIONS, p.get("SubscriptionArn", ""))
        return {}
    if operation in ("ListSubscriptions", "ListSubscriptionsByTopic"):
        listed = [s for s in subscriptions if operation == "ListSubscriptions" or s["TopicArn"] == topic_arn]
        return {"Subscriptions": [{k: v for k, v in s.items() if k != "Attributes"} for s in listed]}
    if operation in ("GetSubscriptionAttributes", "SetSubscriptionAttributes"):
        sub = sm.nosql.get(_SUBSCRIPTIONS, p.get("SubscriptionArn", ""))
        if sub is None:
            raise AwsServiceError("NotFoundException", "Subscription does not exist", status=404)
        if operation == "GetSubscriptionAttributes":
            return {"Attributes": {**{k: v for k, v in sub.items() if k != "Attributes"}, **sub["Attributes"]}}
        sub["Attributes"][p["AttributeName"]] = p.get("AttributeValue", "")
        sm.nosql.put(_SUBSCRIPTIONS, sub["SubscriptionArn"], sub)
        return {}

    if operation == "Publish":
        if not topic_arn:  # SMS to a phone number
            return {"MessageId": str(uuid.uuid4())}
        _topic(sm, topic_arn)
        message = p.get("Message", "")
        if p.get("MessageStructure") == "json":  # {"default": …, "sqs": …}
            per_protocol = json.loads(message)
            message = per_protocol.get("sqs", per_protocol.get("default", ""))
        return {"MessageId": publish(sm, topic_arn, {**p, "Message": message})}
    if operation == "PublishBatch":
        _topic(sm, topic_arn)
        return {"Successful": [{"Id": e["Id"], "MessageId": publish(sm, topic_arn, e)}
                               for e in p.get("PublishBatchRequestEntries", [])], "Failed": []}
    return None


# -- EventBridge -----------------------------------------------------------------------

def _rule_key(bus: str, name: str) -> str:
    return f"{bus}/{name}"


def _bus_name(value: Optional[str]) -> str:
    return (value or "default").rsplit("/", 1)[-1]


def _rule(sm: "StorageManager", p: dict) -> dict:
    rule = sm.nosql.get(_RULES, _rule_key(_bus_name(p.get("EventBusName")), p.get("Name") or p.get("Rule", "")))
    if rule is None:
        raise AwsServiceError("ResourceNotFoundException", f"Rule {p.get('Name') or p.get('Rule')} does not exist.")
    return rule


def _target_input(target: dict, event: dict) -> str:
    if "Input" in target:
        return target["Input"]
    if target.get("InputPath"):
        value: Any = event
        for part in target["InputPath"].lstrip("$.").split("."):
            value = value.get(part) if isinstance(value, dict) else None
        return json.dumps(value)
    return json.dumps(event)


def _route(sm: "StorageManager", bus: str, event: dict) -> None:
    for record in sm.nosql.list(_RULES):
        rule = record["value"]
        pattern = _pattern(rule.get("EventPattern"))
        if rule["EventBusName"] != bus or rule.get("State") == "DISABLED" or not pattern \
                or not pattern_matches(pattern, event):
            continue
        for target in rule.get("Targets", []):
            service, name = target["Arn"].split(":")[2], target["Arn"].rsplit(":", 1)[-1]
            if service == "sqs":
                _send(sm, name, _target_input(target, event), None)
            elif service == "sns":
                publish(sm, target["Arn"], {"Message": _target_input(target, event)})
            elif service == "kinesis":
                put_record(sm, name.split("/")[-1], _target_input(target, event).encode(), event["id"])


def handle_events(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)
    region, bus = region_for(req), _bus_name(p.get("EventBusName"))

    if operation == "CreateEventBus":
        arn = f"arn:aws:events:{region}:{account_id()}:event-bus/{p['Name']}"
        sm.nosql.put(_BUSES, p["Name"], {"Name": p["Name"], "Arn": arn})
        return {"EventBusArn": arn}
    if operation == "DeleteEventBus":
        sm.nosql.delete(_BUSES, p.get("Name", ""))
        return {}
    if operation == "ListEventBuses":
        default = {"Name": "default", "Arn": f"arn:aws:events:{region}:{account_id()}:event-bus/default"}
        return {"EventBuses": [default, *(r["value"] for r in sm.nosql.list(_BUSES))]}

    if operation == "PutRule":
        key = _rule_key(bus, p["Name"])
        prefix = "" if bus == "default" else f"{bus}/"
        rule = {**(sm.nosql.get(_RULES, key) or {"Targets": []}),
                **{k: v for k, v in p.items() if k in ("Name", "EventPattern", "ScheduleExpression", "State",
                                                        "Description", "RoleArn")},
                "EventBusName": bus, "Arn": f"arn:aws:events:{region}:{account_id()}:rule/{prefix}{p['Name']}"}
        rule.setdefault("State", "ENABLED")
        sm.nosql.put(_RULES, key, rule)
        return {"RuleArn": rule["Arn"]}
    if operation == "DescribeRule":
        return {k: v for k, v in _rule(sm, p).items() if k != "Targets"}
    if operation in ("EnableRule", "DisableRule"):
        rule = _rule(sm, p)
        rule["State"] = "ENABLED" if operation == "EnableRule" else "DISABLED"
        sm.nosql.put(_RULES, _rule_key(bus, rule["Name"]), rule)
        return {}
    if operation == "DeleteRule":
        sm.nosql.delete(_RULES, _rule_key(bus, p.get("Name", "")))
        return {}
    if operation == "ListRules":
        rules = [r["value"] for r in sm.nosql.list(_RULES)
                 if r["value"]["EventBusName"] == bus and r["value"]["Name"].startswith(p.get("NamePrefix") or "")]
        return {"Rules": [{k: v for k, v in r.items() if k != "Targets"} for r in rules]}
    if operation in ("PutTargets", "RemoveTargets"):
        rule = _rule(sm, p)
        drop = {t["Id"] for t in p.get("Targets", [])} | set(p.get("Ids", []))
        rule["Targets"] = [t for t in rule["Targets"] if t["Id"] not in drop] + list(p.get("Targets", []))
        sm.nosql.put(_RULES, _rule_key(bus, rule["Name"]), rule)
        return {"FailedEntryCount": 0, "FailedEntries": []}
    if operation == "ListTargetsByRule":
        return {"Targets": _rule(sm, p)["Targets"]}

    if operation == "PutEvents":
        entries: List[dict] = []
        for entry in p.get("Entries", []):
            event = {"version": "0", "id": str(uuid.uuid4()), "detail-type": entry.get("DetailType", ""),
                     "source": entry.get("Source", ""), "account": account_id(),
                     "time": str(entry.get("Time") or utc_now()), "region": region,
                     "resources": entry.get("Resources", []), "detail": json.loads(entry.get("Detail") or "{}")}
            _route(sm, _bus_name(entry.get("EventBusName")), event)
            entries.append({"EventId": event["id"]})
        return {"FailedEntryCount": 0, "Entries": entries}
    if operation == "TestEventPattern":
        return {"Result": pattern_matches(json.loads(p["EventPattern"]), json.loads(p["Event"]))}
    return None


# -- Kinesis -----------------------------------------------------------------------------

def _shard_id(index: int) -> str:
    return f"shardId-{index:012d}"


def _stream(sm: "StorageManager", p: dict) -> dict:
    name = p.get("StreamName") or (p.get("StreamARN") or "").rsplit("/", 1)[-1]
    stream = sm.nosql.get(_STREAMS, name)
    if stream is None:
        if is_strict():
            raise AwsServiceError("ResourceNotFoundException", f"Stream {name} under account {account_id()} not found.")
        stream = {"StreamName": name, "ShardCount": 1}  # lenient: an unknown stream has one shard
    return stream


def _records(sm: "StorageManager", stream: str, shard: str) -> List[dict]:
    return sorted((r["value"] for r in sm.nosql.list(f"kinesis_{stream}") if r["value"]["ShardId"] == shard),
                  key=lambda r: int(r["SequenceNumber"]))


def put_record(sm: "StorageManager", stream: str, data: Any, partition_key: str) -> dict:
    count = (sm.nosql.get(_STREAMS, stream) or {}).get("ShardCount", 1)
    shard = _shard_id(int(hashlib.md5(partition_key.encode()).hexdigest(), 16) % count)  # noqa: S324
    sequence = f"{len(sm.nosql.list(f'kinesis_{stream}')) + 1:056d}"
    data = data.encode() if isinstance(data, str) else bytes(data)
    sm.nosql.put(f"kinesis_{stream}", sequence, {
        "SequenceNumber": sequence, "ShardId": shard, "PartitionKey": partition_key,
        "Data": base64.b64encode(data).decode(), "ApproximateArrivalTimestamp": utc_now()})
    return {"ShardId": shard, "SequenceNumber": sequence}


def _iterator(stream: str, shard: str, after: int) -> str:
    return base64.b64encode(json.dumps([stream, shard, after]).encode()).decode()


def handle_kinesis(sm: "StorageManager", req: dict, operation: str, params: Optional[dict] = None) -> Optional[dict]:
    p = params if params is not None else api_params(req)

    if operation == "CreateStream":
        name, count = p["StreamName"], int(p.get("ShardCount") or 1)
        sm.nosql.put(_STREAMS, name, {"StreamName": name, "ShardCount": count})
        return {}
    if operation == "DeleteStream":
        sm.nosql.delete(_STREAMS, _stream(sm, p)["StreamName"])
        return {}
    if operation == "ListStreams":
        names = sorted(r["key"] for r in sm.nosql.list(_STREAMS))
        return {"StreamNames": names, "HasMoreStreams": False}
    if operation in ("DescribeStream", "DescribeStreamSummary", "ListShards"):
        stream = _stream(sm, p)
        name, count = stream["StreamName"], stream["ShardCount"]
        step = 2 ** 128 // count
        shards = [{"ShardId": _shard_id(i), "HashKeyRange": {"StartingHashKey": str(i * step),
                                                              "EndingHashKey": str((i + 1) * step - 1)},
                   "SequenceNumberRange": {"StartingSequenceNumber": "0"}} for i in range(count)]
        if operation == "ListShards":
            return {"Shards": shards}
        description = {"StreamName": name, "StreamStatus": "ACTIVE", "RetentionPeriodHours": 24,
                       "StreamARN": f"arn:aws:kinesis:{region_for(req)}:{account_id()}:stream/{name}",
                       "StreamCreationTimestamp": utc_now(), "EnhancedMonitoring": [], "EncryptionType": "NONE"}
        if operation == "DescribeStreamSummary":
            return {"StreamDescriptionSummary": {**description, "OpenShardCount": count}}
        return {"StreamDescription": {**description, "Shards": shards, "HasMoreShards": False}}

    if operation == "PutRecord":
        return put_record(sm, _stream(sm, p)["StreamName"], p.get("Data", b""), p.get("PartitionKey", ""))
    if operation == "PutRecords":
        name = _stream(sm, p)["StreamName"]
        return {"FailedRecordCount": 0, "Records": [put_record(sm, name, r.get("Data", b""), r.get("PartitionKey", ""))
                                                   for r in p.get("Records", [])]}
    if operation == "GetShardIterator":
        name, shard, kind = _stream(sm, p)["StreamName"], p["ShardId"], p.get("ShardIteratorType", "TRIM_HORIZON")
        records = _records(sm, name, shard)
        after = {"TRIM_HORIZON": 0, "LATEST": int(records[-1]["SequenceNumber"]) if records else 0,
                 "AT_SEQUENCE_NUMBER": int(p.get("StartingSequenceNumber") or 1) - 1,
                 "AFTER_SEQUENCE_NUMBER": int(p.get("StartingSequenceNumber") or 0)}.get(kind)
        if kind == "AT_TIMESTAMP":
            stamp = p.get("Timestamp")
            start = stamp.isoformat() if hasattr(stamp, "isoformat") else str(stamp)
            after = max((int(r["SequenceNumber"]) for r in records if r["ApproximateArrivalTimestamp"] < start),
                        default=0)
        return {"ShardIterator": _iterator(name, shard, after or 0)}
    if operation == "GetRecords":
        name, shard, after = json.loads(base64.b64decode(p["ShardIterator"]))
        batch = [r for r in _records(sm, name, shard) if int(r["SequenceNumber"]) > after][:int(p.get("Limit") or 10000)]
        last = int(batch[-1]["SequenceNumber"]) if batch else after
        return {"Records": [{**{k: v for k, v in r.items() if k != "ShardId"}, "Data": base64.b64decode(r["Data"])}
                            for r in batch],
                "NextShardIterator": _iterator(name, shard, last), "MillisBehindLatest": 0}
    return None
