import datetime
import json

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody

pytestmark = pytest.mark.mockmesh(providers=["aws"])


# ---------------------------------------------------------------------------
# S3
# ---------------------------------------------------------------------------

def test_s3_round_trip_returns_streaming_body(mockmesh):
    s3 = boto3.client("s3")
    s3.create_bucket(Bucket="docs")
    s3.put_object(Bucket="docs", Key="a/b.txt", Body=b"hello", ContentType="text/plain",
                  Metadata={"owner": "me"})

    obj = s3.get_object(Bucket="docs", Key="a/b.txt")
    assert isinstance(obj["Body"], StreamingBody)
    assert obj["Body"].read() == b"hello"
    assert obj["ContentType"] == "text/plain"
    assert obj["Metadata"] == {"owner": "me"}
    assert obj["ContentLength"] == 5
    assert isinstance(obj["LastModified"], datetime.datetime)

    head = s3.head_object(Bucket="docs", Key="a/b.txt")
    assert head["ETag"] == obj["ETag"]


def test_s3_missing_key_returns_builtin_default(mockmesh):
    # Unknown objects fall back to the built-in default response (an empty object),
    # so code reading data the test never stored keeps working.
    s3 = boto3.client("s3")
    obj = s3.get_object(Bucket="docs", Key="nope")
    assert obj["Body"].read() == b""


def test_s3_missing_key_can_raise_via_handler(mockmesh):
    from mockmesh import AwsServiceError

    @mockmesh.register_handler("aws", "s3.GetObject")
    def strict(params, storage):
        if storage.s3_get(params["Bucket"], params["Key"]) is None:
            raise AwsServiceError("NoSuchKey", "The specified key does not exist.", status=404)

    s3 = boto3.client("s3")
    s3.put_object(Bucket="docs", Key="yes", Body=b"1")
    assert s3.get_object(Bucket="docs", Key="yes")["Body"].read() == b"1"
    with pytest.raises(s3.exceptions.NoSuchKey):
        s3.get_object(Bucket="docs", Key="nope")


def test_s3_range_and_listing_with_delimiter(mockmesh):
    s3 = boto3.client("s3")
    for key in ("logs/2024/a.log", "logs/2024/b.log", "logs/2025/c.log", "readme.md"):
        s3.put_object(Bucket="b", Key=key, Body=b"0123456789")

    assert s3.get_object(Bucket="b", Key="readme.md", Range="bytes=2-4")["Body"].read() == b"234"

    listing = s3.list_objects_v2(Bucket="b", Prefix="logs/", Delimiter="/")
    assert [p["Prefix"] for p in listing["CommonPrefixes"]] == ["logs/2024/", "logs/2025/"]

    page = s3.list_objects_v2(Bucket="b", MaxKeys=2)
    assert page["IsTruncated"] and page["KeyCount"] == 2
    rest = s3.list_objects_v2(Bucket="b", ContinuationToken=page["NextContinuationToken"])
    assert [o["Key"] for o in page["Contents"] + rest["Contents"]] == sorted(
        ["logs/2024/a.log", "logs/2024/b.log", "logs/2025/c.log", "readme.md"])


def test_s3_copy_delete_and_multipart(mockmesh):
    s3 = boto3.client("s3")
    s3.put_object(Bucket="b", Key="src", Body=b"data")
    s3.copy_object(Bucket="b", Key="dst", CopySource={"Bucket": "b", "Key": "src"})
    assert s3.get_object(Bucket="b", Key="dst")["Body"].read() == b"data"

    upload = s3.create_multipart_upload(Bucket="b", Key="big")
    parts = []
    for n, chunk in enumerate((b"part-1|", b"part-2"), start=1):
        etag = s3.upload_part(Bucket="b", Key="big", UploadId=upload["UploadId"], PartNumber=n, Body=chunk)["ETag"]
        parts.append({"PartNumber": n, "ETag": etag})
    s3.complete_multipart_upload(Bucket="b", Key="big", UploadId=upload["UploadId"],
                                 MultipartUpload={"Parts": parts})
    assert s3.get_object(Bucket="b", Key="big")["Body"].read() == b"part-1|part-2"

    s3.delete_objects(Bucket="b", Delete={"Objects": [{"Key": "src"}, {"Key": "dst"}]})
    assert [o["Key"] for o in s3.list_objects_v2(Bucket="b").get("Contents", [])] == ["big"]


def test_s3_keys_cannot_escape_workspace(mockmesh):
    s3 = boto3.client("s3")
    s3.put_object(Bucket="b", Key="../../escape.txt", Body=b"x")
    assert s3.get_object(Bucket="b", Key="../../escape.txt")["Body"].read() == b"x"
    assert not (mockmesh.workspace.parent / "escape.txt").exists()
    assert all(mockmesh.workspace in p.parents for p in mockmesh.workspace.rglob("*escape*"))


# ---------------------------------------------------------------------------
# DynamoDB
# ---------------------------------------------------------------------------

@pytest.fixture
def orders_table(mockmesh):
    ddb = boto3.client("dynamodb")
    ddb.create_table(
        TableName="Orders",
        KeySchema=[{"AttributeName": "customer", "KeyType": "HASH"},
                   {"AttributeName": "order_id", "KeyType": "RANGE"}],
        AttributeDefinitions=[{"AttributeName": "customer", "AttributeType": "S"},
                              {"AttributeName": "order_id", "AttributeType": "N"}],
        BillingMode="PAY_PER_REQUEST",
    )
    return ddb


def test_dynamodb_composite_keys_and_types(orders_table):
    ddb = orders_table
    for i in (1, 2, 3):
        ddb.put_item(TableName="Orders", Item={"customer": {"S": "alice"}, "order_id": {"N": str(i)},
                                               "total": {"N": str(i * 10)}, "paid": {"BOOL": i % 2 == 1}})
    ddb.put_item(TableName="Orders", Item={"customer": {"S": "bob"}, "order_id": {"N": "1"},
                                           "total": {"N": "99"}})

    item = ddb.get_item(TableName="Orders", Key={"customer": {"S": "alice"}, "order_id": {"N": "2"}})["Item"]
    assert item["total"] == {"N": "20"} and item["paid"] == {"BOOL": False}

    res = ddb.query(TableName="Orders", KeyConditionExpression="customer = :c AND order_id >= :o",
                    ExpressionAttributeValues={":c": {"S": "alice"}, ":o": {"N": "2"}},
                    ScanIndexForward=False)
    assert [i["order_id"]["N"] for i in res["Items"]] == ["3", "2"]


def test_dynamodb_resource_api(orders_table):
    table = boto3.resource("dynamodb").Table("Orders")
    table.put_item(Item={"customer": "carol", "order_id": 7, "tags": ["a", "b"], "meta": {"x": 1}})
    item = table.get_item(Key={"customer": "carol", "order_id": 7})["Item"]
    assert item["tags"] == ["a", "b"] and item["meta"] == {"x": 1} and item["order_id"] == 7


def test_dynamodb_conditions_and_updates(orders_table):
    ddb = orders_table
    key = {"customer": {"S": "alice"}, "order_id": {"N": "1"}}
    ddb.put_item(TableName="Orders", Item={**key, "total": {"N": "10"}},
                 ConditionExpression="attribute_not_exists(customer)")
    with pytest.raises(ddb.exceptions.ConditionalCheckFailedException):
        ddb.put_item(TableName="Orders", Item={**key, "total": {"N": "0"}},
                     ConditionExpression="attribute_not_exists(customer)")

    updated = ddb.update_item(
        TableName="Orders", Key=key,
        UpdateExpression="SET total = total + :inc, #s = :s ADD visits :one",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":inc": {"N": "5"}, ":s": {"S": "paid"}, ":one": {"N": "1"}},
        ReturnValues="ALL_NEW",
    )["Attributes"]
    assert updated["total"] == {"N": "15"} and updated["status"] == {"S": "paid"} and updated["visits"] == {"N": "1"}


def test_dynamodb_scan_filter_pagination_and_transactions(orders_table):
    ddb = orders_table
    ddb.transact_write_items(TransactItems=[
        {"Put": {"TableName": "Orders", "Item": {"customer": {"S": "t"}, "order_id": {"N": str(i)},
                                                 "total": {"N": str(i)}}}}
        for i in range(5)
    ])
    big = ddb.scan(TableName="Orders", FilterExpression="total > :n",
                   ExpressionAttributeValues={":n": {"N": "2"}})
    assert sorted(i["order_id"]["N"] for i in big["Items"]) == ["3", "4"]

    first = ddb.scan(TableName="Orders", Limit=2)
    assert len(first["Items"]) == 2 and "LastEvaluatedKey" in first

    with pytest.raises(ClientError) as err:
        ddb.transact_write_items(TransactItems=[
            {"Put": {"TableName": "Orders", "Item": {"customer": {"S": "t"}, "order_id": {"N": "9"}}}},
            {"ConditionCheck": {"TableName": "Orders", "Key": {"customer": {"S": "t"}, "order_id": {"N": "0"}},
                                "ConditionExpression": "attribute_not_exists(customer)"}},
        ])
    assert err.value.response["Error"]["Code"] == "TransactionCanceledException"
    assert "Item" not in ddb.get_item(TableName="Orders", Key={"customer": {"S": "t"}, "order_id": {"N": "9"}})


# ---------------------------------------------------------------------------
# SQS, SSM, Secrets Manager
# ---------------------------------------------------------------------------

def test_sqs_send_receive_delete(mockmesh):
    sqs = boto3.client("sqs")
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    assert sqs.get_queue_url(QueueName="jobs")["QueueUrl"] == url
    sqs.send_message(QueueUrl=url, MessageBody=json.dumps({"job": 1}),
                     MessageAttributes={"kind": {"DataType": "String", "StringValue": "x"}})

    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])
    assert attrs["Attributes"]["ApproximateNumberOfMessages"] == "1"

    msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, MessageAttributeNames=["All"])["Messages"]
    assert json.loads(msgs[0]["Body"]) == {"job": 1}
    sqs.delete_message(QueueUrl=url, ReceiptHandle=msgs[0]["ReceiptHandle"])
    assert "Messages" not in sqs.receive_message(QueueUrl=url) or not sqs.receive_message(QueueUrl=url)["Messages"]


def test_ssm_and_secrets(mockmesh):
    ssm = boto3.client("ssm")
    ssm.put_parameter(Name="/app/db/host", Value="db.local", Type="String")
    ssm.put_parameter(Name="/app/db/port", Value="5432", Type="String")
    ssm.put_parameter(Name="/app/db/host", Value="db2.local", Type="String", Overwrite=True)
    assert ssm.get_parameter(Name="/app/db/host")["Parameter"]["Value"] == "db2.local"
    names = {p["Name"] for p in ssm.get_parameters_by_path(Path="/app", Recursive=True)["Parameters"]}
    assert names == {"/app/db/host", "/app/db/port"}

    sm = boto3.client("secretsmanager")
    arn = sm.create_secret(Name="api", SecretString='{"key": "v1"}')["ARN"]
    sm.put_secret_value(SecretId="api", SecretString='{"key": "v2"}')
    assert json.loads(sm.get_secret_value(SecretId=arn)["SecretString"]) == {"key": "v2"}


# ---------------------------------------------------------------------------
# Rules and custom handlers
# ---------------------------------------------------------------------------

def test_dict_handler_and_modeled_error(mockmesh):
    @mockmesh.register_handler("aws", "lambda.Invoke")
    def invoke(params):
        return {"StatusCode": 200, "Payload": json.dumps({"echo": params["FunctionName"]})}

    out = boto3.client("lambda").invoke(FunctionName="greeter", Payload=b"{}")
    assert json.loads(out["Payload"].read()) == {"echo": "greeter"}

    mockmesh.register_handler("aws", "sqs.GetQueueUrl", lambda: {
        "__status__": 400, "Error": {"Code": "AWS.SimpleQueueService.NonExistentQueue", "Message": "nope"}})
    with pytest.raises(ClientError) as err:
        boto3.client("sqs").get_queue_url(QueueName="missing")
    assert "NonExistentQueue" in err.value.response["Error"]["Code"]


def test_user_rule_overrides_builtin(tmp_path):
    import mockmesh as mm

    rules = {"aws": {"rules": [{"match": {"service": "sts", "operation": "GetCallerIdentity"},
                                "response": {"body": {"Account": "999999999999", "Arn": "arn:aws:iam::999999999999:user/t",
                                                      "UserId": "T"}}}]}}
    (tmp_path / "rules.json").write_text(json.dumps(rules))
    with mm.engine(config_path=str(tmp_path / "rules.json"), persist=False, providers=["aws"]):
        assert boto3.client("sts").get_caller_identity()["Account"] == "999999999999"
