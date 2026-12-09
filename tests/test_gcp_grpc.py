"""google-cloud-* gRPC clients are answered by the same GCP emulators as REST calls."""
import pytest

pubsub_v1 = pytest.importorskip("google.cloud.pubsub_v1")
from google.api_core import exceptions  # noqa: E402


@pytest.fixture
def gcp(monkeypatch, caplog):
    import mockmesh

    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)  # no ADC needed
    monkeypatch.delenv("PUBSUB_EMULATOR_HOST", raising=False)
    engine = mockmesh.initialize(persist=False, providers=["gcp"])
    yield engine
    mockmesh.shutdown()
    assert not [r for r in caplog.records if r.name.startswith("google.auth")], "google-auth warned"


def test_pubsub_publish_pull_acknowledge(gcp):
    publisher, subscriber = pubsub_v1.PublisherClient(), pubsub_v1.SubscriberClient()
    topic = publisher.topic_path("demo", "orders")
    subscription = subscriber.subscription_path("demo", "orders-sub")

    assert publisher.create_topic(name=topic).name == topic
    assert subscriber.create_subscription(name=subscription, topic=topic).topic == topic
    ids = [publisher.publish(topic, f"order-{i}".encode(), kind="test").result(timeout=10) for i in range(3)]
    assert len(set(ids)) == 3

    pulled = subscriber.pull(subscription=subscription, max_messages=10)
    assert [m.message.data for m in pulled.received_messages] == [b"order-0", b"order-1", b"order-2"]
    subscriber.acknowledge(subscription=subscription, ack_ids=[m.ack_id for m in pulled.received_messages])

    grpc_calls = [c for c in gcp.calls if c.service == "pubsub"]
    assert {c.operation for c in grpc_calls} >= {"pubsub.create", "pubsub.publish", "pubsub.pull"}


def test_handlers_by_grpc_method_and_error_mapping(gcp):
    publisher = pubsub_v1.PublisherClient()

    @gcp.register_handler("gcp", "google.pubsub.v1.Publisher/GetTopic")
    def missing():
        return 404, {"error": {"code": 404, "message": "Resource not found", "status": "NOT_FOUND"}}

    with pytest.raises(exceptions.NotFound, match="Resource not found"):
        publisher.get_topic(topic=publisher.topic_path("demo", "nope"))


def test_subscribe_streams_messages_and_skips_idle_polls(gcp):
    import threading
    import time

    publisher, subscriber = pubsub_v1.PublisherClient(), pubsub_v1.SubscriberClient()
    topic = publisher.topic_path("demo", "events")
    subscription = subscriber.subscription_path("demo", "events-sub")
    publisher.create_topic(name=topic)
    subscriber.create_subscription(name=subscription, topic=topic)

    received, all_in = [], threading.Event()

    def callback(message):
        received.append(message.data)
        message.ack()
        if len(received) == 3:
            all_in.set()

    future = subscriber.subscribe(subscription, callback=callback)
    time.sleep(0.2)  # an idle stream polls, but idle polls are not recorded
    for i in range(3):
        publisher.publish(topic, f"e{i}".encode()).result(timeout=5)
    assert all_in.wait(5), received
    future.cancel()
    future.result(timeout=5)

    assert sorted(received) == [b"e0", b"e1", b"e2"]
    pulls = [c for c in gcp.calls if c.operation == "pubsub.pull"]
    assert pulls and all(c.status == 200 for c in pulls)
    assert len(pulls) <= 3  # only polls that delivered messages
    acked = [i for c in gcp.calls.filter(operation="pubsub.acknowledge") for i in c.params["ackIds"]]
    assert len(acked) == 3  # acks may be batched into fewer requests


def test_async_clients(gcp):
    import asyncio

    from google.pubsub_v1.services.publisher import PublisherAsyncClient
    from google.pubsub_v1.services.subscriber import SubscriberAsyncClient

    async def main():
        publisher, subscriber = PublisherAsyncClient(), SubscriberAsyncClient()
        topic, subscription = "projects/demo/topics/async", "projects/demo/subscriptions/async"
        await publisher.create_topic(name=topic)
        await subscriber.create_subscription(name=subscription, topic=topic)
        await publisher.publish(topic=topic, messages=[{"data": b"hi"}])
        pulled = await subscriber.pull(subscription=subscription, max_messages=5)
        with pytest.raises(exceptions.MethodNotImplemented):
            async for _ in await subscriber.streaming_pull(requests=iter(())):
                pass
        await publisher.transport.close()
        await subscriber.transport.close()
        return [m.message.data for m in pulled.received_messages]

    assert asyncio.run(main()) == [b"hi"]


def test_secret_manager_versions(gcp):
    secretmanager = pytest.importorskip("google.cloud.secretmanager")
    from mockmesh.interceptors.gcp.secretmanager import crc32c

    client = secretmanager.SecretManagerServiceClient()
    secret = client.create_secret(parent="projects/demo", secret_id="db-pass",
                                  secret={"replication": {"automatic": {}}})
    assert secret.name == "projects/demo/secrets/db-pass"
    client.add_secret_version(parent=secret.name, payload={"data": b"v1"})
    client.add_secret_version(parent=secret.name, payload={"data": b"v2"})

    latest = client.access_secret_version(name=f"{secret.name}/versions/latest")
    assert latest.payload.data == b"v2" and latest.payload.data_crc32c == crc32c(b"v2")
    assert client.access_secret_version(name=f"{secret.name}/versions/1").payload.data == b"v1"


def test_other_grpc_targets_are_untouched(gcp):
    import grpc

    channel = grpc.insecure_channel("localhost:50051")
    assert type(channel).__module__.startswith("grpc")
    channel.close()


def test_secret_manager_version_states(gcp):
    secretmanager = pytest.importorskip("google.cloud.secretmanager")
    client = secretmanager.SecretManagerServiceClient()
    parent = client.secret_path("demo", "db")
    client.create_secret(parent="projects/demo", secret_id="db", secret={"replication": {"automatic": {}}})
    for value in (b"one", b"two"):
        client.add_secret_version(parent=parent, payload={"data": value})
    assert [v.name.rsplit("/", 1)[1] for v in client.list_secret_versions(parent=parent)] == ["2", "1"]

    client.disable_secret_version(name=f"{parent}/versions/2")
    with pytest.raises(exceptions.FailedPrecondition):
        client.access_secret_version(name=f"{parent}/versions/latest")
    client.enable_secret_version(name=f"{parent}/versions/2")
    assert client.access_secret_version(name=f"{parent}/versions/latest").payload.data == b"two"

    client.destroy_secret_version(name=f"{parent}/versions/1")
    with pytest.raises(exceptions.FailedPrecondition):
        client.access_secret_version(name=f"{parent}/versions/1")
    with pytest.raises(exceptions.FailedPrecondition):
        client.enable_secret_version(name=f"{parent}/versions/1")

    client.update_secret(secret={"name": parent, "labels": {"team": "ops"}}, update_mask={"paths": ["labels"]})
    assert dict(client.get_secret(name=parent).labels) == {"team": "ops"}
    assert len(list(client.list_secret_versions(parent=parent))) == 2   # updating didn't add a version
