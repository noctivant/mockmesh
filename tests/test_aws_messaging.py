"""SNS and EventBridge fan-out to SQS."""
import json

import pytest

boto3 = pytest.importorskip("boto3")


def _clients():
    return [boto3.client(name, region_name="us-east-1") for name in ("sns", "sqs", "events")]


def _queue(sqs, name):
    url = sqs.create_queue(QueueName=name)["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    return url, arn


def _bodies(sqs, url):
    messages = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", [])
    return [m["Body"] for m in messages]


def test_sns_fans_out_to_sqs_with_filter_policies(mockmesh):
    sns, sqs, _ = _clients()
    topic = sns.create_topic(Name="orders")["TopicArn"]
    all_url, all_arn = _queue(sqs, "all-orders")
    big_url, big_arn = _queue(sqs, "big-eu-orders")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=all_arn)
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=big_arn, Attributes={
        "RawMessageDelivery": "true",
        "FilterPolicy": json.dumps({"region": [{"prefix": "eu-"}], "total": [{"numeric": [">=", 100]}]})})

    def attributes(region, total):
        return {"region": {"DataType": "String", "StringValue": region},
                "total": {"DataType": "Number", "StringValue": str(total)}}

    sns.publish(TopicArn=topic, Message='{"id": 1}', Subject="new", MessageAttributes=attributes("eu-west", 250))
    sns.publish(TopicArn=topic, Message='{"id": 2}', MessageAttributes=attributes("us-east", 900))
    sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=[
        {"Id": "a", "Message": '{"id": 3}', "MessageAttributes": attributes("eu-north", 5)}])

    envelopes = [json.loads(b) for b in _bodies(sqs, all_url)]
    assert sorted(json.loads(e["Message"])["id"] for e in envelopes) == [1, 2, 3]
    first = next(e for e in envelopes if e.get("Subject") == "new")
    assert first["Type"] == "Notification" and first["TopicArn"] == topic
    assert first["MessageAttributes"]["region"] == {"Type": "String", "Value": "eu-west"}
    assert _bodies(sqs, big_url) == ['{"id": 1}']  # raw delivery, only the matching message

    subscriptions = sns.list_subscriptions_by_topic(TopicArn=topic)["Subscriptions"]
    assert {s["Endpoint"] for s in subscriptions} == {all_arn, big_arn}
    sns.unsubscribe(SubscriptionArn=subscriptions[0]["SubscriptionArn"])
    assert len(sns.list_subscriptions()["Subscriptions"]) == 1


def test_sns_filter_on_message_body(mockmesh):
    sns, sqs, _ = _clients()
    topic = sns.create_topic(Name="payments")["TopicArn"]
    url, arn = _queue(sqs, "refunds")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={
        "FilterPolicyScope": "MessageBody", "RawMessageDelivery": "true",
        "FilterPolicy": json.dumps({"payment": {"type": ["refund"], "flagged": [{"exists": False}]}})})
    for body in ({"payment": {"type": "refund"}}, {"payment": {"type": "charge"}},
                 {"payment": {"type": "refund", "flagged": True}}):
        sns.publish(TopicArn=topic, Message=json.dumps(body))
    assert _bodies(sqs, url) == [json.dumps({"payment": {"type": "refund"}})]


def test_eventbridge_rules_route_events_to_queues_and_topics(mockmesh):
    sns, sqs, events = _clients()
    events.create_event_bus(Name="shop")
    audit_url, audit_arn = _queue(sqs, "audit")
    alerts_url, alerts_arn = _queue(sqs, "alerts")
    topic = sns.create_topic(Name="ops")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=alerts_arn, Attributes={"RawMessageDelivery": "true"})

    events.put_rule(Name="all-orders", EventBusName="shop", EventPattern=json.dumps({"source": ["shop.orders"]}))
    events.put_targets(Rule="all-orders", EventBusName="shop", Targets=[{"Id": "audit", "Arn": audit_arn}])
    events.put_rule(Name="failed", EventBusName="shop", EventPattern=json.dumps(
        {"detail-type": ["OrderFailed"], "detail": {"amount": [{"numeric": [">", 50]}]}}))
    events.put_targets(Rule="failed", EventBusName="shop",
                       Targets=[{"Id": "ops", "Arn": topic, "InputPath": "$.detail"}])

    result = events.put_events(Entries=[
        {"Source": "shop.orders", "DetailType": "OrderFailed", "Detail": json.dumps({"amount": 80}),
         "EventBusName": "shop"},
        {"Source": "shop.orders", "DetailType": "OrderFailed", "Detail": json.dumps({"amount": 10}),
         "EventBusName": "shop"},
        {"Source": "shop.orders", "DetailType": "OrderPlaced", "Detail": "{}"},  # default bus: no rules
    ])
    assert result["FailedEntryCount"] == 0 and len(result["Entries"]) == 3
    audited = [json.loads(b) for b in _bodies(sqs, audit_url)]
    assert sorted(e["detail"]["amount"] for e in audited) == [10, 80]
    assert audited[0]["source"] == "shop.orders" and audited[0]["account"]
    assert _bodies(sqs, alerts_url) == ['{"amount": 80}']

    events.disable_rule(Name="all-orders", EventBusName="shop")
    events.put_events(Entries=[{"Source": "shop.orders", "DetailType": "X", "Detail": "{}", "EventBusName": "shop"}])
    assert _bodies(sqs, audit_url) == []
    assert events.test_event_pattern(EventPattern=json.dumps({"source": [{"anything-but": "aws.ec2"}]}),
                                     Event=json.dumps({"source": "shop", "id": "1", "detail-type": "x",
                                                       "account": "1", "time": "t", "region": "r",
                                                       "resources": [], "detail": {}}))["Result"] is True
    with pytest.raises(events.exceptions.ResourceNotFoundException):
        events.describe_rule(Name="missing", EventBusName="shop")


def test_strict_mode_rejects_unknown_topics():
    import mockmesh

    mockmesh.initialize(persist=False, providers=["aws"], strict=True)
    sns = boto3.client("sns", region_name="us-east-1")
    with pytest.raises(sns.exceptions.NotFoundException):
        sns.publish(TopicArn="arn:aws:sns:us-east-1:123456789012:nope", Message="x")


def test_kinesis_shards_iterators_and_eventbridge_targets(mockmesh):
    kinesis = boto3.client("kinesis", region_name="us-east-1")
    events = boto3.client("events", region_name="us-east-1")
    kinesis.create_stream(StreamName="clicks", ShardCount=2)
    kinesis.get_waiter("stream_exists").wait(StreamName="clicks")
    shards = [s["ShardId"] for s in kinesis.list_shards(StreamName="clicks")["Shards"]]
    assert shards == ["shardId-000000000000", "shardId-000000000001"]

    first = kinesis.put_record(StreamName="clicks", Data=b"\x00binary", PartitionKey="user-1")
    kinesis.put_records(StreamName="clicks", Records=[{"Data": f"click-{i}".encode(), "PartitionKey": "user-1"}
                                                      for i in range(3)])
    shard = first["ShardId"]
    iterator = kinesis.get_shard_iterator(StreamName="clicks", ShardId=shard,
                                          ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
    page = kinesis.get_records(ShardIterator=iterator, Limit=2)
    assert [r["Data"] for r in page["Records"]] == [b"\x00binary", b"click-0"]
    rest = kinesis.get_records(ShardIterator=page["NextShardIterator"])
    assert [r["Data"] for r in rest["Records"]] == [b"click-1", b"click-2"]
    after = kinesis.get_shard_iterator(StreamName="clicks", ShardId=shard, ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                                       StartingSequenceNumber=first["SequenceNumber"])["ShardIterator"]
    assert len(kinesis.get_records(ShardIterator=after)["Records"]) == 3

    latest = kinesis.get_shard_iterator(StreamName="clicks", ShardId="shardId-000000000000",
                                        ShardIteratorType="LATEST")["ShardIterator"]
    events.put_rule(Name="to-stream", EventPattern=json.dumps({"source": ["web"]}))
    events.put_targets(Rule="to-stream", Targets=[{"Id": "k", "Arn": "arn:aws:kinesis:us-east-1:1:stream/clicks"}])
    events.put_events(Entries=[{"Source": "web", "DetailType": "Click", "Detail": "{}"}])
    shipped = [r for s in shards for r in kinesis.get_records(ShardIterator=kinesis.get_shard_iterator(
        StreamName="clicks", ShardId=s, ShardIteratorType="TRIM_HORIZON")["ShardIterator"])["Records"]]
    assert sum(json.loads(r["Data"]).get("source") == "web" for r in shipped if r["Data"].startswith(b"{")) == 1
    assert kinesis.get_records(ShardIterator=latest)["MillisBehindLatest"] == 0
