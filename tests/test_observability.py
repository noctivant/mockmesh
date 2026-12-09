import json

import pytest
import requests

import mockmesh
from mockmesh import AwsServiceError


@pytest.fixture
def spans():
    """A TracerProvider whose finished spans are collected in memory."""
    trace_sdk = pytest.importorskip("opentelemetry.sdk.trace")
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = trace_sdk.TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def test_journal_records_source_and_status_for_every_call(mockmesh):
    import boto3

    mockmesh.register_handler("http", "GET https://api.example.com/*", lambda: (201, {"ok": True}))
    requests.get("https://api.example.com/a")
    requests.get("https://unknown.example.net/b")
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket="b", Key="k", Body=b"x")
    s3.get_object(Bucket="b", Key="k")

    handled = mockmesh.calls.filter(provider="http", source="handler")
    assert [(c.operation, c.status) for c in handled] == [("GET https://api.example.com/a", 201)]
    assert mockmesh.calls.count(provider="http") == 2
    assert [c.operation for c in mockmesh.calls.filter(provider="aws")] == ["PutObject", "GetObject"]
    assert mockmesh.calls.filter(operation="Get*", provider="aws")[0].service == "s3"
    assert mockmesh.calls.last.operation == "GetObject"
    assert all(c.duration_ms >= 0 and c.ok for c in mockmesh.calls)

    mockmesh.reset()
    assert len(mockmesh.calls) == 0


def test_module_level_calls_helper():
    engine = mockmesh.initialize(persist=False)
    requests.get("https://api.example.com/x")
    assert mockmesh.calls() is engine.calls
    assert len(mockmesh.calls()) == 1


def test_journal_size_is_bounded():
    with mockmesh.engine(persist=False, journal_size=3) as engine:
        for i in range(5):
            requests.get(f"https://api.example.com/{i}")
        assert [c.target for c in engine.calls] == [f"https://api.example.com/{i}" for i in (2, 3, 4)]


def test_opentelemetry_spans_follow_semantic_conventions(spans):
    import boto3
    import redis

    provider, exporter = spans
    with mockmesh.engine(persist=False, telemetry=provider) as engine:
        assert engine.telemetry_enabled
        boto3.client("s3", region_name="us-east-1").put_object(Bucket="b", Key="k", Body=b"x")
        status = requests.post("https://api.example.com/orders", json={"id": 1}).status_code
        redis.Redis().set("greeting", "hi")

    by_name = {s.name: s for s in exporter.get_finished_spans()}
    aws = by_name["s3.PutObject"].attributes
    assert aws["rpc.system"] == "aws-api" and aws["rpc.service"] == "s3" and aws["rpc.method"] == "PutObject"
    assert aws["mockmesh.provider"] == "aws" and aws["mockmesh.source"] in ("state", "emulator")

    http = by_name["POST api.example.com"].attributes
    assert http["http.request.method"] == "POST"
    assert http["url.full"] == "https://api.example.com/orders"
    assert http["http.response.status_code"] == status

    cache = by_name["SET greeting"].attributes
    assert cache["db.system"] == "redis" and cache["db.operation.name"] == "SET"
    assert "mockmesh.request" not in cache  # payloads are opt-in


def test_payload_capture_is_opt_in(spans):
    provider, exporter = spans
    with mockmesh.engine(persist=False, telemetry=provider, capture_payloads=True):
        requests.post("https://api.example.com/orders", json={"id": 7})
    (span,) = exporter.get_finished_spans()
    assert json.loads(span.attributes["mockmesh.request"]) == {"id": 7}


def test_telemetry_can_be_disabled(spans):
    provider, exporter = spans
    with mockmesh.engine(persist=False, telemetry=False) as engine:
        requests.get("https://api.example.com/x")
        assert not engine.telemetry_enabled
        assert len(engine.calls) == 1  # the journal still works
    assert exporter.get_finished_spans() == ()


def test_failed_emulator_is_recorded_with_its_error():
    with mockmesh.engine(persist=False) as engine:
        def explode(*_args, **_kwargs):
            raise RuntimeError("emulator bug")

        engine.pipeline.run(mockmesh.Call(provider="http", operation="probe"), explode, generic="fallback")
        (record,) = engine.calls.filter(operation="probe")
        assert record.source == "generic" and "emulator bug" in record.fields["emulator_error"]


def test_idle_polls_are_not_recorded(spans):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    provider, exporter = spans
    with mockmesh.engine(persist=False, telemetry=provider) as engine:
        producer = confluent_kafka.Producer({"bootstrap.servers": "x"})
        consumer = confluent_kafka.Consumer({"group.id": "g", "bootstrap.servers": "x"})
        producer.produce("jobs", b"one")
        consumer.subscribe(["jobs"])
        assert consumer.poll(0).value() == b"one"
        assert consumer.poll(0) is None and consumer.poll(0) is None   # idle

        assert [c.operation for c in engine.calls.filter(provider="kafka")] == ["produce", "consume"]
    names = sorted(s.name for s in exporter.get_finished_spans())
    assert names == ["consume jobs", "produce jobs"]


def test_service_errors_are_recorded_with_their_status(mockmesh):
    boto3 = pytest.importorskip("boto3")

    def gone(**_):
        raise AwsServiceError("NoSuchKey", "The specified key does not exist.", status=404)

    mockmesh.register_handler("aws", "s3.GetObject", gone)
    s3 = boto3.client("s3", region_name="us-east-1")
    with pytest.raises(s3.exceptions.NoSuchKey):
        s3.get_object(Bucket="b", Key="k")
    record = mockmesh.calls.last
    assert (record.source, record.status, record.ok) == ("handler", 404, False)
