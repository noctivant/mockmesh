"""Client adapters (Redis, MongoDB, SQL, Kafka) answer through the shared pipeline."""
import json

import pytest

import mockmesh


def _engine_with_rules(tmp_path, rules):
    path = tmp_path / "rules.json"
    path.write_text(json.dumps(rules))
    return mockmesh.initialize(config_path=str(path), persist=False)


def test_redis_rules_handlers_and_journal(tmp_path):
    redis = pytest.importorskip("redis")
    engine = _engine_with_rules(tmp_path, {"redis": {"rules": [
        {"match": {"operation": "GET", "key": "flag:*"}, "response": {"body": "on"}},
    ]}})
    r = redis.Redis(decode_responses=True)

    assert r.get("flag:beta") == "on"                      # rule
    r.set("plain", "v")
    assert r.get("plain") == "v"                           # emulator
    engine.register_handler("redis", "INCR", lambda key: 41 if key == "hits" else None)
    assert r.incr("hits") == 41                            # handler
    assert r.incr("other") == 1                            # handler declined → emulator

    r.setex("session", 30, "x")                            # SETEX uses SET internally …
    ops = [(c.operation, c.target, c.source) for c in engine.calls.filter(provider="redis")]
    assert ops[0] == ("GET", "flag:beta", "rule")
    assert ("INCR", "hits", "handler") in ops
    assert [o for o, *_ in ops].count("SET") == 1          # … but is recorded once
    assert ops[-1][0] == "SETEX"


def test_redis_rule_bodies_follow_decode_responses(tmp_path):
    redis = pytest.importorskip("redis")
    _engine_with_rules(tmp_path, {"redis": {"rules": [
        {"match": {"operation": "MGET"}, "response": {"body": ["a", None]}},
    ]}})
    assert redis.Redis().mget(["x", "y"]) == [b"a", None]
    assert redis.Redis(decode_responses=True).mget(["x", "y"]) == ["a", None]


def test_mongodb_rules_and_handlers(tmp_path):
    pymongo = pytest.importorskip("pymongo")
    engine = _engine_with_rules(tmp_path, {"mongodb": {"rules": [
        {"match": {"collection": "plans", "operation": "find"},
         "response": {"body": [{"name": "free"}, {"name": "pro"}]}},
    ]}})
    db = pymongo.MongoClient()["app"]

    assert [p["name"] for p in db.plans.find({})] == ["free", "pro"]
    assert [p["name"] for p in db.plans.find({}).limit(1)] == ["free"]   # still a cursor

    engine.register_handler("mongodb", "users.find_one",
                            lambda filter: {"name": "stub"} if filter == {"vip": True} else None)
    db.users.insert_one({"name": "ada"})
    assert db.users.find_one({"vip": True}) == {"name": "stub"}
    assert db.users.find_one({"name": "ada"})["name"] == "ada"

    sources = {(c.operation, c.source) for c in engine.calls.filter(provider="mongodb")}
    assert {("find", "rule"), ("find_one", "handler"), ("insert_one", "emulator")} <= sources
    assert engine.calls.filter(provider="mongodb", operation="insert_one")[0].target == "app.users"


def test_sql_rules_and_driver_errors_pass_through(tmp_path):
    psycopg2 = pytest.importorskip("psycopg2")
    engine = _engine_with_rules(tmp_path, {"sql": {"rules": [
        {"match": {"statement": "SELECT * FROM plans*"}, "response": {"body": [{"id": 1, "name": "pro"}]}},
    ]}})
    cur = psycopg2.connect(dbname="shop").cursor()

    cur.execute("SELECT * FROM plans WHERE active")
    assert cur.fetchall() == [(1, "pro")]
    assert [d[0] for d in cur.description] == ["id", "name"]

    cur.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    cur.execute("INSERT INTO t VALUES (1)")
    with pytest.raises(psycopg2.IntegrityError):           # the driver's own error, not a fallback
        cur.execute("INSERT INTO t VALUES (1)")

    record = engine.calls.filter(provider="sql", source="rule")[0]
    assert (record.operation, record.fields["database"], record.fields["driver"]) == ("SELECT", "shop", "psycopg2")


def test_kafka_rules_match_operation(tmp_path):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    engine = _engine_with_rules(tmp_path, {"kafka": {"rules": [
        {"match": {"topic": "prices", "operation": "consume"},
         "response": {"consume": {"value": {"sku": "A", "price": 5}}}},
        {"match": {"topic": "prices", "operation": "produce"},
         "response": {"produce": {"partition": 3}}},
    ]}})
    delivered = []
    producer = confluent_kafka.Producer({"bootstrap.servers": "x"})
    producer.produce("prices", b"{}", on_delivery=lambda err, msg: delivered.append(msg.partition()))
    assert delivered == [3]

    consumer = confluent_kafka.Consumer({"group.id": "g", "bootstrap.servers": "x"})
    consumer.subscribe(["prices"])
    assert json.loads(consumer.poll(1).value()) == {"sku": "A", "price": 5}
    assert engine.calls.filter(provider="kafka", operation="consume")[0].source == "rule"
