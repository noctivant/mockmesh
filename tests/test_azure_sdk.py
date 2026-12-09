"""The real Azure SDK clients against MockMesh's wire-level emulators."""
import json

import pytest

import mockmesh

STORAGE = ("DefaultEndpointsProtocol=https;AccountName=mockaccount;"
           "AccountKey=bW9ja2tleQ==;EndpointSuffix=core.windows.net")
SERVICE_BUS = "Endpoint=sb://mock.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=bW9jaw=="
APP_CONFIG = "Endpoint=https://mock-config.azconfig.io;Id=mock-id;Secret=bW9ja2tleQ=="


def test_blob_containers_metadata_and_listing(mockmesh):
    blob = pytest.importorskip("azure.storage.blob")
    from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError

    service = blob.BlobServiceClient.from_connection_string(STORAGE)
    container = service.create_container("reports")
    with pytest.raises(ResourceExistsError):
        service.create_container("reports")

    for name in ("2024/jan.csv", "2024/feb.csv", "2025/jan.csv", "readme.txt"):
        container.upload_blob(name, b"a,b\n", metadata={"owner": "ops"},
                              content_settings=blob.ContentSettings(content_type="text/csv"))

    assert sorted(b.name for b in container.list_blobs(name_starts_with="2024/")) == ["2024/feb.csv", "2024/jan.csv"]
    top = sorted(item.name for item in container.walk_blobs(delimiter="/"))
    assert top == ["2024/", "2025/", "readme.txt"]

    props = container.get_blob_client("2024/jan.csv").get_blob_properties()
    assert props.metadata == {"owner": "ops"}
    assert props.content_settings.content_type == "text/csv"
    assert props.size == 4

    with pytest.raises(ResourceNotFoundError):
        container.get_blob_client("missing.txt").get_blob_properties()
    assert "reports" in [c.name for c in service.list_containers()]


def test_storage_queue_visibility_and_receipts(mockmesh):
    queue = pytest.importorskip("azure.storage.queue")
    qc = queue.QueueClient.from_connection_string(STORAGE, queue_name="tasks")
    qc.create_queue()
    for i in range(3):
        qc.send_message(json.dumps({"task": i}))

    assert qc.get_queue_properties().approximate_message_count == 3
    assert len(qc.peek_messages(max_messages=5)) == 3

    batch = list(qc.receive_messages(messages_per_page=2, max_messages=2))
    assert [json.loads(m.content)["task"] for m in batch] == [0, 1]
    assert all(m.dequeue_count == 1 for m in batch)
    remaining = list(qc.receive_messages())               # received ones stay invisible
    assert [json.loads(m.content)["task"] for m in remaining] == [2]

    for m in batch + remaining:
        qc.delete_message(m)
    assert qc.get_queue_properties().approximate_message_count == 0


def test_table_entities_and_queries(mockmesh):
    tables = pytest.importorskip("azure.data.tables")
    tc = tables.TableClient.from_connection_string(STORAGE, table_name="employees")
    tc.create_table()
    tc.create_entity({"PartitionKey": "eng", "RowKey": "1", "name": "Ada", "level": 3})
    tc.create_entity({"PartitionKey": "eng", "RowKey": "2", "name": "Alan", "level": 2})
    tc.create_entity({"PartitionKey": "ops", "RowKey": "3", "name": "Grace", "level": 4})

    assert tc.get_entity("eng", "1")["name"] == "Ada"
    eng = list(tc.query_entities("PartitionKey eq 'eng'"))
    assert sorted(e["name"] for e in eng) == ["Ada", "Alan"]

    tc.upsert_entity({"PartitionKey": "eng", "RowKey": "1", "name": "Ada", "level": 4})
    assert tc.get_entity("eng", "1")["level"] == 4
    tc.delete_entity("ops", "3")
    assert len(list(tc.list_entities())) == 2


def test_app_configuration_labels_filters_and_locks(mockmesh):
    appconfig = pytest.importorskip("azure.appconfiguration")
    from azure.core.exceptions import HttpResponseError, ResourceNotFoundError

    client = appconfig.AzureAppConfigurationClient.from_connection_string(APP_CONFIG)
    client.set_configuration_setting(appconfig.ConfigurationSetting(key="app/color", value="blue", label="prod"))
    client.set_configuration_setting(appconfig.ConfigurationSetting(key="app/color", value="red", label="dev"))
    client.set_configuration_setting(appconfig.ConfigurationSetting(key="db/host", value="localhost"))

    assert client.get_configuration_setting(key="app/color", label="prod").value == "blue"
    assert sorted(s.label for s in client.list_configuration_settings(key_filter="app/*")) == ["dev", "prod"]
    assert [s.key for s in client.list_configuration_settings(label_filter="dev")] == ["app/color"]

    client.set_read_only(client.get_configuration_setting(key="db/host"))
    with pytest.raises(HttpResponseError):
        client.delete_configuration_setting(key="db/host")
    client.set_read_only(client.get_configuration_setting(key="db/host"), read_only=False)
    client.delete_configuration_setting(key="db/host")
    with pytest.raises(ResourceNotFoundError):
        client.get_configuration_setting(key="db/host")


def test_service_bus_round_trip_handlers_and_rules(tmp_path):
    servicebus = pytest.importorskip("azure.servicebus")
    rules = {"azure": {"rules": [
        {"match": {"service": "servicebus", "operation": "receive", "entity": "audit"},
         "response": {"body": [{"event": "login"}]}},
    ]}}
    (tmp_path / "rules.json").write_text(json.dumps(rules))
    engine = mockmesh.initialize(config_path=str(tmp_path / "rules.json"), persist=False)

    with servicebus.ServiceBusClient.from_connection_string(SERVICE_BUS) as sb:
        with sb.get_queue_sender(queue_name="orders") as sender:
            sender.send_messages([servicebus.ServiceBusMessage(json.dumps({"id": i})) for i in range(2)])
        with sb.get_queue_receiver(queue_name="orders") as receiver:
            got = receiver.receive_messages(max_message_count=5)
            assert [json.loads(b"".join(m.body))["id"] for m in got] == [0, 1]
            for m in got:
                receiver.complete_message(m)

        with sb.get_queue_receiver(queue_name="audit") as receiver:   # rule
            assert [json.loads(b"".join(m.body)) for m in receiver.receive_messages()] == [{"event": "login"}]

        engine.register_handler("azure", "servicebus.receive:alerts", lambda: ["disk full"])
        with sb.get_queue_receiver(queue_name="alerts") as receiver:  # handler
            assert [b"".join(m.body) for m in receiver.receive_messages()] == [b"disk full"]

    sources = [(c.operation, c.target, c.source) for c in engine.calls.filter(service="servicebus")]
    assert sources == [("send", "orders", "emulator"), ("receive", "orders", "emulator"),
                       ("receive", "audit", "rule"), ("receive", "alerts", "handler")]


@pytest.mark.parametrize("kind", ["default", "client_secret", "managed_identity"])
def test_azure_identity_credentials_work_against_key_vault(mockmesh, monkeypatch, kind):
    identity = pytest.importorskip("azure.identity")
    secrets = pytest.importorskip("azure.keyvault.secrets")
    for var in ("AZURE_CLIENT_ID", "AZURE_TENANT_ID", "AZURE_CLIENT_SECRET", "AZURE_FEDERATED_TOKEN_FILE",
                "AZURE_AUTHORITY_HOST", "IDENTITY_ENDPOINT", "IDENTITY_HEADER", "MSI_ENDPOINT", "MSI_SECRET"):
        monkeypatch.delenv(var, raising=False)
    credential = {
        "default": lambda: identity.DefaultAzureCredential(),
        "client_secret": lambda: identity.ClientSecretCredential("contoso-tenant", "app-id", "app-secret"),
        "managed_identity": lambda: identity.ManagedIdentityCredential(),
    }[kind]()

    client = secrets.SecretClient("https://ops.vault.azure.net", credential)
    client.set_secret("db-password", "s3cr3t")
    assert client.get_secret("db-password").value == "s3cr3t"


def test_service_bus_settlement_dead_letter_and_topics(mockmesh):
    servicebus = pytest.importorskip("azure.servicebus")
    from mockmesh.interceptors.azure.utils import MockAzureCredential

    client = servicebus.ServiceBusClient("mock.servicebus.windows.net", MockAzureCredential())
    with client.get_queue_sender("orders") as sender:
        sender.send_messages([servicebus.ServiceBusMessage("a", application_properties={"kind": "new"}),
                              servicebus.ServiceBusMessage("b"), servicebus.ServiceBusMessage("c")])
    with client.get_queue_receiver("orders") as receiver:
        first, second, third = receiver.receive_messages(max_message_count=3)
        assert (str(first), first.application_properties, first.delivery_count) == ("a", {"kind": "new"}, 1)
        receiver.abandon_message(first)                       # back on the queue
        receiver.dead_letter_message(second, reason="invalid")
        receiver.defer_message(third)
        again = receiver.receive_messages(max_message_count=5)
        assert [(str(m), m.delivery_count) for m in again] == [("a", 2)]
        receiver.complete_message(again[0])
        assert [str(m) for m in receiver.receive_deferred_messages([third.sequence_number])] == ["c"]
        assert receiver.receive_messages(max_message_count=5) == []
    with client.get_queue_receiver("orders", sub_queue=servicebus.ServiceBusSubQueue.DEAD_LETTER) as dlq:
        [dead] = dlq.receive_messages()
        assert (str(dead), dead.dead_letter_reason) == ("b", "invalid")

    with client.get_topic_sender("events") as topic:
        topic.send_messages(servicebus.ServiceBusMessage("early"))
    billing = client.get_subscription_receiver("events", "billing")
    audit = client.get_subscription_receiver("events", "audit")
    with client.get_topic_sender("events") as topic:
        topic.send_messages(servicebus.ServiceBusMessage("late"))
    assert [str(m) for m in billing] == [str(m) for m in audit] == ["early", "late"]


def test_event_hubs_callback_api_checkpoints_and_legacy_batches(mockmesh):
    eventhub = pytest.importorskip("azure.eventhub")
    EventData = eventhub.EventData
    conn = SERVICE_BUS + ";EntityPath=orders"

    producer = eventhub.EventHubProducerClient.from_connection_string(conn)
    assert producer.eventhub_name == "orders" and producer.get_partition_ids() == ["0", "1"]
    batch = producer.create_batch(partition_key="customer-1")
    batch.add(EventData('{"n": 1}'))
    batch.add(EventData(b"\x00raw"))
    producer.send_batch(batch)
    producer.send_event(EventData("solo"), partition_id="0")

    seen = []

    def on_event(context, event):
        seen.append((context.partition_id, event.sequence_number, b"".join(event.body)))
        context.update_checkpoint(event)

    consumer = eventhub.EventHubConsumerClient.from_connection_string(conn, consumer_group="$Default")
    with consumer:
        consumer.receive(on_event=on_event)
    assert sorted(seen) == [("0", 0, b"solo"), ("1", 0, b'{"n": 1}'), ("1", 1, b"\x00raw")]
    seen.clear()
    consumer.receive(on_event=on_event)  # every event was checkpointed
    assert seen == []
    consumer.receive(on_event=on_event, starting_position="-1")
    assert len(seen) == 3

    batches = []
    analytics = eventhub.EventHubConsumerClient.from_connection_string(conn, "analytics")
    analytics.receive_batch(lambda ctx, events: batches.append((ctx.partition_id, len(events))),
                            max_batch_size=1, partition_id="1")
    assert batches == [("1", 1), ("1", 1)]  # each consumer group has its own position

    errors = []
    analytics.receive(on_event=lambda ctx, e: 1 / 0, on_error=lambda ctx, exc: errors.append(type(exc)),
                      starting_position="-1", partition_id="0")
    assert errors == [ZeroDivisionError]

    legacy = eventhub.EventHubConsumerClient.from_connection_string(conn, "legacy")
    first = legacy.receive_batch(partition_id="0", max_batch_size=1)  # the 0.1.0 list form
    assert len(first) == 1 and len(legacy.receive_batch("0", 10)) == 2
    assert {c.operation for c in mockmesh.calls.filter(provider="azure")} == {"send", "receive"}



def test_service_bus_admin_client_and_subscription_filters(mockmesh):
    servicebus = pytest.importorskip("azure.servicebus")
    from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
    from azure.servicebus.management import (
        CorrelationRuleFilter,
        ServiceBusAdministrationClient,
        SqlRuleFilter,
    )

    admin = ServiceBusAdministrationClient.from_connection_string(SERVICE_BUS)
    admin.create_queue("jobs", max_delivery_count=5)
    with pytest.raises(ResourceExistsError):
        admin.create_queue("jobs")
    assert admin.get_queue("jobs").max_delivery_count == 5
    admin.create_topic("orders")
    for name in ("big-red", "vip", "everything"):
        admin.create_subscription("orders", name)
    admin.delete_rule("orders", "big-red", "$Default")
    admin.create_rule("orders", "big-red", "big", filter=SqlRuleFilter(
        "color = 'red' AND quantity > 10 AND NOT EXISTS(test) AND sys.Label LIKE 'order%'"))
    admin.delete_rule("orders", "vip", "$Default")
    admin.create_rule("orders", "vip", "tier", filter=CorrelationRuleFilter(properties={"tier": "gold"}))
    assert [r.filter.sql_expression for r in admin.list_rules("orders", "big-red")] == [
        "color = 'red' AND quantity > 10 AND NOT EXISTS(test) AND sys.Label LIKE 'order%'"]

    with servicebus.ServiceBusClient.from_connection_string(SERVICE_BUS) as client:
        with client.get_topic_sender("orders") as sender:
            for subject, props in (("order.created", {"color": "red", "quantity": 20}),
                                   ("order.created", {"color": "red", "quantity": 5, "tier": "gold"}),
                                   ("order.created", {"color": "red", "quantity": 50, "test": True}),
                                   ("refund", {"color": "red", "quantity": 99})):
                sender.send_messages(servicebus.ServiceBusMessage("x", subject=subject, application_properties=props))
        with client.get_queue_sender("jobs") as sender:
            sender.send_messages([servicebus.ServiceBusMessage("a"), servicebus.ServiceBusMessage("b")])

    counts = {name: admin.get_subscription_runtime_properties("orders", name).active_message_count
              for name in ("big-red", "vip", "everything")}
    assert counts == {"big-red": 1, "vip": 1, "everything": 4}
    assert admin.get_queue_runtime_properties("jobs").active_message_count == 2
    assert [s.name for s in admin.list_subscriptions("orders")] == ["big-red", "vip", "everything"]
    admin.delete_queue("jobs")
    with pytest.raises(ResourceNotFoundError):
        admin.get_queue("jobs")
