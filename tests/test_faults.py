"""Fault injection: errors, throttling and latency on top of normal answers."""
import json
import time

import pytest

import mockmesh


def test_aws_fault_fails_the_first_attempts_then_recovers(mockmesh):
    boto3 = pytest.importorskip("boto3")
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket="b", Key="k", Body=b"data")
    fault = mockmesh.inject_fault("aws", "s3.GetObject", status=503, times=2,
                                  body={"Error": {"Code": "SlowDown", "Message": "Reduce your request rate."}})

    def attempt():
        try:
            return s3.get_object(Bucket="b", Key="k")["Body"].read()
        except s3.exceptions.ClientError as err:
            return err.response["Error"]["Code"]

    assert [attempt() for _ in range(3)] == ["SlowDown", "SlowDown", b"data"]
    assert (fault.seen, fault.injected) == (3, 2)
    assert [c.source for c in mockmesh.calls.filter(operation="GetObject")] == ["fault", "fault", "state"]


def test_http_rate_is_reproducible_and_after_throttles(mockmesh):
    requests = pytest.importorskip("requests")
    mockmesh.inject_fault("http", "GET https://api.example.com/items", status=429, headers={"Retry-After": "1"},
                          rate=0.5, seed=7)
    first = [requests.get("https://api.example.com/items").status_code for _ in range(10)]
    assert set(first) == {200, 429} and 0 < first.count(429) < 10

    mockmesh.clear_faults()
    again = mockmesh.inject_fault("http", "GET https://api.example.com/items", status=429, rate=0.5, seed=7)
    assert [requests.get("https://api.example.com/items").status_code for _ in range(10)] == first
    again.remove()

    mockmesh.inject_fault("http", "GET https://api.example.com/quota*", status=429, after=2)
    assert [requests.get("https://api.example.com/quota").status_code for _ in range(4)] == [200, 200, 429, 429]


def test_exceptions_for_providers_without_status_codes(mockmesh):
    redis = pytest.importorskip("redis")
    pymysql = pytest.importorskip("pymysql")

    mockmesh.inject_fault("redis", "GET:session:*", exception="redis.exceptions.ConnectionError",
                          message="connection reset")
    client = redis.Redis()
    client.set("session:1", "a")
    client.set("other", "b")
    with pytest.raises(redis.exceptions.ConnectionError, match="connection reset"):
        client.get("session:1")
    assert client.get("other") == b"b"

    mockmesh.inject_fault("sql", "INSERT*", exception=pymysql.err.OperationalError(2013, "Lost connection"), times=1)
    cursor = pymysql.connect(database="shop").cursor()
    cursor.execute("CREATE TABLE t (x INT)")
    with pytest.raises(pymysql.err.OperationalError):
        cursor.execute("INSERT INTO t VALUES (1)")
    cursor.execute("INSERT INTO t VALUES (2)")  # the retry goes through
    cursor.execute("SELECT x FROM t")
    assert cursor.fetchall() == [(2,)]


def test_grpc_clients_get_native_errors(mockmesh):
    secretmanager = pytest.importorskip("google.cloud.secretmanager")
    from google.api_core import exceptions

    mockmesh.inject_fault("gcp", match={"service": "secretmanager"}, status=403, times=1,
                          body={"error": {"code": 403, "message": "denied", "status": "PERMISSION_DENIED"}})
    client = secretmanager.SecretManagerServiceClient()
    with pytest.raises(exceptions.PermissionDenied):
        client.list_secrets(parent="projects/p")
    assert list(client.list_secrets(parent="projects/p")) == []


def test_faults_from_a_config_file(tmp_path):
    requests = pytest.importorskip("requests")
    config = tmp_path / "faults.json"
    config.write_text(json.dumps({"http": {"rules": [
        {"match": {"url": "https://api.example.com/flaky*", "method": "GET"}, "fault": {"times": 1},
         "response": {"status": 503, "body": {"error": "unavailable"}}},
        {"match": {"url": "https://api.example.com/slow"}, "fault": {"delay_ms": 80}},
    ]}}))
    mockmesh.validate_config(config)
    mockmesh.initialize(persist=False, config_path=config)

    assert [requests.get("https://api.example.com/flaky").status_code for _ in range(3)] == [503, 200, 200]
    started = time.perf_counter()
    assert requests.get("https://api.example.com/slow").json()["mocked"] is True  # latency only
    assert time.perf_counter() - started >= 0.08


def test_fault_rules_are_validated(tmp_path):
    config = tmp_path / "bad.json"
    config.write_text(json.dumps({"http": {"rules": [
        {"match": {}, "fault": {"rate": 2, "times": -1, "delya_ms": 5}}]}}))
    with pytest.raises(mockmesh.ConfigError) as err:
        mockmesh.validate_config(config)
    text = str(err.value)
    assert "rate" in text and "times" in text and "did you mean 'delay_ms'" in text


def test_journal_assertions(mockmesh):
    boto3 = pytest.importorskip("boto3")
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket="reports", Key="a.csv", Body=b"x")
    s3.put_object(Bucket="reports", Key="b.csv", Body=b"y")

    assert len(mockmesh.calls.assert_called(provider="aws", operation="PutObject", times=2)) == 2
    mockmesh.calls.assert_called(operation="PutObject", params={"Bucket": "reports", "Key": "b.*"})
    mockmesh.calls.assert_not_called(operation="DeleteObject")
    with pytest.raises(AssertionError, match=r"(?s)found 2.*Recent calls:.*aws PutObject"):
        mockmesh.calls.assert_called(operation="PutObject", times=1)
