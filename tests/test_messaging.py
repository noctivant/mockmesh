import json

import pytest

pytestmark = pytest.mark.mockmesh(providers=["kafka", "rabbitmq"])


def test_confluent_round_trip_with_consumer_groups(mockmesh):
    ck = pytest.importorskip("confluent_kafka")
    producer = ck.Producer({"bootstrap.servers": "localhost:9092"})
    delivered = []
    for i in range(3):
        producer.produce("orders", key=f"k{i}", value=json.dumps({"n": i}),
                         on_delivery=lambda err, msg: delivered.append((err, msg.offset())))
    producer.flush()
    assert delivered == [(None, 0), (None, 1), (None, 2)]

    a = ck.Consumer({"group.id": "a"})
    a.subscribe(["orders"])
    assert [json.loads(a.poll(1).value())["n"] for _ in range(3)] == [0, 1, 2]
    assert a.poll(0.1) is None

    b = ck.Consumer({"group.id": "b"})  # independent position
    b.subscribe(["orders"])
    msg = b.poll(1)
    assert (msg.key(), msg.topic(), msg.offset()) == (b"k0", "orders", 0)


def test_kafka_canned_message_for_unused_topic(mockmesh):
    ck = pytest.importorskip("confluent_kafka")
    consumer = ck.Consumer({"group.id": "g"})
    consumer.subscribe(["never-produced"])
    assert consumer.poll(1).value()  # built-in sample from the defaults


def test_kafka_python_serializers(mockmesh):
    kafka = pytest.importorskip("kafka")
    producer = kafka.KafkaProducer(value_serializer=lambda v: json.dumps(v).encode())
    meta = producer.send("users", {"id": 1}).get(timeout=1)
    producer.send("users", {"id": 2})
    assert (meta.topic, meta.offset) == ("users", 0)

    consumer = kafka.KafkaConsumer("users", group_id="x", value_deserializer=json.loads)
    assert [r.value for r in consumer] == [{"id": 1}, {"id": 2}]
    assert consumer.poll(timeout_ms=10) == {}


def test_kafka_user_rule_and_custom_handler(tmp_path):
    ck = pytest.importorskip("confluent_kafka")
    import mockmesh

    rules = {"kafka": {"rules": [{"match": {"topic": "prices"},
                                  "response": {"consume": {"value": {"sku": "A", "price": 9}}}}]}}
    (tmp_path / "rules.json").write_text(json.dumps(rules))
    with mockmesh.engine(config_path=str(tmp_path / "rules.json"), persist=False, providers=["kafka"]) as mm:
        consumer = ck.Consumer({"group.id": "g"})
        consumer.subscribe(["prices"])
        assert json.loads(consumer.poll(1).value()) == {"sku": "A", "price": 9}

        mm.register_handler("kafka", "consume:alerts", lambda topic: {"value": f"hello {topic}"})
        consumer.subscribe(["alerts"])
        assert consumer.poll(1).value() == b"hello alerts"


def test_rabbitmq_exchange_routing_and_ack(mockmesh):
    pika = pytest.importorskip("pika")
    conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    ch = conn.channel()
    ch.exchange_declare("events", exchange_type="topic")
    queue = ch.queue_declare("").method.queue
    ch.queue_bind(queue, "events", "order.*")

    ch.basic_publish("events", "order.created", json.dumps({"a": 1}),
                     pika.BasicProperties(content_type="application/json", headers={"h": "1"}))
    ch.basic_publish("events", "user.created", "not routed")

    method, props, body = ch.basic_get(queue)
    assert json.loads(body) == {"a": 1}
    assert props.headers == {"h": "1"} and method.routing_key == "order.created"
    assert ch.basic_get(queue) == (None, None, None)


def test_rabbitmq_start_consuming_returns_when_drained(mockmesh):
    pika = pytest.importorskip("pika")
    ch = pika.BlockingConnection().channel()
    ch.queue_declare("work")
    for i in range(3):
        ch.basic_publish("", "work", f"job{i}")

    seen = []

    def on_message(channel, method, props, body):
        seen.append(body)
        channel.basic_ack(method.delivery_tag)

    ch.basic_consume("work", on_message)
    ch.start_consuming()
    assert seen == [b"job0", b"job1", b"job2"]


def test_rabbitmq_nack_requeues(mockmesh):
    pika = pytest.importorskip("pika")
    ch = pika.BlockingConnection().channel()
    ch.basic_publish("", "retry", "again")
    method, _, _ = ch.basic_get("retry")
    ch.basic_nack(method.delivery_tag, requeue=True)
    method, _, body = ch.basic_get("retry")
    assert body == b"again" and method.redelivered


def test_messages_are_cleared_by_reset(mockmesh):
    ck = pytest.importorskip("confluent_kafka")
    ck.Producer({}).produce("t", b"x")
    mockmesh.reset()
    consumer = ck.Consumer({"group.id": "g"})
    consumer.subscribe(["t"])
    msg = consumer.poll(1)
    assert msg is None or msg.value() != b"x"
