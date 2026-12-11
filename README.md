# MockMesh

[![PyPI version](https://img.shields.io/pypi/v/mockmesh.svg)](https://pypi.org/project/mockmesh/)
[![Python versions](https://img.shields.io/pypi/pyversions/mockmesh.svg)](https://pypi.org/project/mockmesh/)
[![License: BSL-1.1](https://img.shields.io/badge/License-BSL--1.1-blue.svg)](https://spdx.org/licenses/BSL-1.1.html)

> **v1.0.0** | Source-available under BSL-1.1 | [Website](https://mockmesh.netlify.app) · [Docs](https://mockmesh.netlify.app/docs/) · [Changelog](https://github.com/noctivant/mockmesh/blob/main/CHANGELOG.md)

> **Run your application locally without touching external services -- no `if ENV == local` required.**

MockMesh intercepts outbound calls to AWS, Azure, GCP, Kafka, RabbitMQ, MongoDB, Redis, SQL databases, and any HTTP endpoint, returning configurable mock responses automatically. Your application code stays completely clean.

Every call -- whatever the provider or client library -- takes the same path: your **custom handler**, then your **rules**, then a stateful **emulator**. Each call is recorded in a **call journal** you can assert on, and can be exported as an **OpenTelemetry** span to the dashboards you already use.

---

## The Problem

```python
# Without MockMesh -- conditional logic pollutes production code
import boto3, os

def get_secret(name):
    if os.getenv("ENV") == "local":
        return {"username": "dev", "password": "dev"}   # hardcoded
    client = boto3.client("secretsmanager")
    return json.loads(client.get_secret_value(SecretId=name)["SecretString"])
```

## The Solution

```python
# With MockMesh -- one line, then your code runs identically everywhere
import mockmesh
mockmesh.initialize()

import boto3, json

def get_secret(name):   # no conditional -- works locally AND in production
    client = boto3.client("secretsmanager")
    return json.loads(client.get_secret_value(SecretId=name)["SecretString"])
```

---

## Installation

```bash
pip install mockmesh
```

MockMesh has **no required dependencies**: it mocks the client libraries your project already uses (`boto3`, `azure-*`, `google-cloud-*`, `requests`, `httpx`, `confluent-kafka`, `pika`, `psycopg2`, `pymongo`, `redis` …) and skips providers whose library isn't installed. Extras pin compatible SDK versions if you want them installed together:

```bash
pip install "mockmesh[aws,kafka]"     # also install boto3 and the Kafka clients
pip install "mockmesh[otel]"          # OpenTelemetry API, to export calls as spans
pip install "mockmesh[all]"           # every supported SDK (what 0.1.0 installed by default)
```

Extras: `http`, `httpx`, `aws`, `azure`, `gcp`, `kafka`, `rabbitmq`, `sql`, `mongodb`, `redis`, `otel`, `all`.

---

## Quick Start

```python
import mockmesh
mockmesh.initialize()

import boto3, requests

s3 = boto3.client("s3", region_name="us-east-1")
s3.put_object(Bucket="my-bucket", Key="hello.txt", Body=b"Hello World")
obj = s3.get_object(Bucket="my-bucket", Key="hello.txt")
print(obj["Body"].read())   # b"Hello World"

r = requests.get("https://api.example.com/data")
print(r.json())   # {"mocked": True}

mockmesh.shutdown()
```

No Docker. No credentials. No configuration files. Writes are stateful -- `PutObject` followed by `GetObject` returns what you put, produced Kafka messages can be consumed, SQL rows can be queried.

State is stored on disk in `./.mockmesh/` and **survives restarts**. Use `persist=False` for a throw-away workspace, or `mockmesh.reset()` to clear everything.

---

## API Reference

### `mockmesh.initialize(**kwargs) -> MockMeshEngine`

Activates all interceptors. Safe to call multiple times: later calls return the running engine (and warn if you pass different arguments -- call `shutdown()` first to re-configure).

Initialize **before** your code looks up `Producer`, `MongoClient`, `psycopg2.connect` & co. Client libraries that are intercepted at the transport level (boto3, the Azure and Google Cloud SDKs, `requests`, `httpx`, `urllib3`, `urllib`) work regardless of import order.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `config_path` | `str \| Path` | `None` | Path to a JSON file with rules for any provider (validated on start-up) |
| `responses_path` | `str \| Path` | `None` | Folder containing provider override files (`aws.json`, `azure.json`, etc.) |
| `storage_path` | `str \| Path` | `./.mockmesh` | Where MockMesh stores persisted data (blobs, NoSQL docs, SQL tables) |
| `fallback_mode` | `str` | `"mock"` | What happens when an interceptor fails: `"mock"`, `"passthrough"`, or `"error"` |
| `on_intercept_error` | `callable` | `None` | Callback `(provider, operation, exception) -> optional_response` called on failure |
| `console_log` | `bool` | `False` | Print log output to stdout (by default, logs only go to `.mockmesh/logs/mockmesh.log`) |
| `json_console` | `bool` | `True` | If `console_log` is True, use JSON format (False = human-readable) |
| `log_level` | `int` | `INFO` | Python logging level for MockMesh's logger (`INFO` = one line per call) |
| `plugins` | `list` | `None` | Explicit list of plugin instances (bypasses auto-detection) |
| `providers` | `list[str]` | `None` | Only mock these providers, e.g. `["aws", "http"]` (default: every installed one) |
| `persist` | `bool` | `True` | `False` keeps all state in a temporary directory that is deleted on `shutdown()` |
| `telemetry` | `bool \| TracerProvider` | `None` | OpenTelemetry spans: `None` = on if `opentelemetry-api` is installed, `False` = off, or a `TracerProvider` to use |
| `capture_payloads` | `bool` | `False` | Add request/response bodies to spans (truncated to 4 KB) |
| `journal_size` | `int` | `1000` | How many recent calls `engine.calls` keeps |
| `strict` | `bool \| list[str]` | `False` | Fail instead of making answers up: unknown operations raise `UnknownOperationError`, missing objects/secrets/topics get the service's 404 (all providers, or only those listed) |
| `record` | `str \| Path` | `None` | Record real responses into this rules file, replay them afterwards (see [Record and replay](https://github.com/noctivant/mockmesh#record-and-replay)) |

```python
engine = mockmesh.initialize(
    config_path="test_overrides.json",
    responses_path="fixtures/",
    storage_path="/tmp/mockmesh-test",
    fallback_mode="error",
    console_log=True,
)
```

### `mockmesh.shutdown()`

Stops all interceptors and restores every patched function. After this, SDK calls hit real services again.

### `mockmesh.reset()`

Clears all mocked state (S3 objects, DynamoDB items, queues, Kafka/RabbitMQ messages, SQL tables, Redis keys …) without restarting. Handy between tests.

### `mockmesh.engine(**kwargs) -> MockMeshEngine`

Same parameters as `initialize()`, but returns a **context manager** instead of a singleton. Use this for scoped test runs:

```python
with mockmesh.engine(fallback_mode="error") as mm:
    run_my_tests()
# interceptors are automatically cleaned up here
```

### `mockmesh.register_handler(provider, operation, handler_fn)`

Register a Python function that answers instead of the built-in behaviour. Return `None` to fall through to the built-in behaviour for that call. Also usable as a decorator; remove it with `mockmesh.unregister_handler(provider, operation)`.

```python
mockmesh.initialize()

mockmesh.register_handler("aws", "s3.GetObject", lambda **kw: {
    "Body": b"custom content",          # returned to boto3 as a StreamingBody
    "ContentType": "text/plain",
})

@mockmesh.register_handler("http", "POST https://api.stripe.com/*")
def charge(url, json):
    return 200, {"id": "ch_1", "amount": json["amount"]}
```

**Operation names** (glob patterns like `s3.*` work everywhere):

| Provider | Operation key | Handler may return |
|---|---|---|
| `aws` | `"s3.GetObject"`, `"GetObject"`, `"dynamodb.*"` | response dict (`"__status__": 400` for errors), or raise `mockmesh.AwsServiceError("NoSuchKey", "...", status=404)` |
| `http` | `"GET https://host/path"`, the URL, or `"https://host/*"` | `(status, body[, headers])`, a body, or a `requests.Response` |
| `gcp` | `"<METHOD> <url>"`, `"pubsub.publish"`, `"storage.get"`, `"secretmanager.*"` | as for `http` |
| `azure` | `"<METHOD> <url>"`, `"<service>.<METHOD>"` (e.g. `"keyvault.GET"`) | as for `http` |
| `kafka` | `"produce"`, `"consume"`, `"consume:<topic>"` | message dict (`{"value": ..., "key": ...}`) or a value |
| `rabbitmq` | `"publish"`, `"consume:<queue>"` | message dict (`{"body": ...}`) or a body |
| `sql` | statement verb (`"SELECT"`) or whole statement (`"SELECT version()"`) | list of row dicts / tuples, or a row count |
| `redis` | command (`"GET"`, `"HSET"`) or `"<COMMAND>:<key>"` (`"GET:feature:*"`) | the command's return value (strings become bytes unless `decode_responses=True`) |
| `mongodb` | method (`"find"`) or `"<collection>.<method>"` (`"users.find_one"`) | what pymongo returns (a list becomes a cursor for `find`/`aggregate`) |
| `azure` (Service Bus / Event Hubs) | `"servicebus.send"`, `"servicebus.receive:<queue>"`, `"eventhubs.receive:<hub>"` | list of message bodies |
| `gcp` (gRPC clients) | the gRPC method, e.g. `"google.pubsub.v1.Publisher/GetTopic"` | as for `http` (JSON body in the API's REST shape) |

Handlers receive only the arguments they name: e.g. `params`, `service`, `storage` (AWS); `url`, `method`, `json`, `headers` (HTTP); `topic`, `value`, `key` (Kafka); `sql`, `params`, `database` (SQL); `key`, `args` (Redis); `filter`, `collection` (MongoDB) -- or `**kwargs` for all of them.

Raising `mockmesh.ServiceError` (or `AwsServiceError`) from a handler is a deliberate error *answer* and reaches your code; any other exception is treated as a handler failure and handled by the fallback mode.

### `mockmesh.register_fallback(provider, fallback_fn)`

Register a per-provider fallback function called when the interceptor fails:

```python
mockmesh.register_fallback("aws", lambda prov, op, exc: {
    "error": str(exc), "provider": prov
})
```

---

## MockMeshEngine Properties

The engine returned by `initialize()` or `engine()` exposes:

| Property | Type | Description |
|---|---|---|
| `engine.storage` | `StorageManager` | Direct access to the storage layer for pre-seeding data |
| `engine.active_providers` | `list[str]` | Which providers were auto-detected and activated (e.g. `["http", "aws", "azure"]`) |
| `engine.fallback_config` | `FallbackConfig` | Access to modify fallback behavior after initialization |
| `engine.response_engine` | `ResponseEngine` | The response resolution engine (advanced usage) |
| `engine.workspace` | `Path` | Directory holding the mocked state |
| `engine.calls` | `CallJournal` | Every intercepted call, newest last (see [Inspecting calls](https://github.com/noctivant/mockmesh#inspecting-calls)) |
| `engine.telemetry_enabled` | `bool` | Whether calls are exported as OpenTelemetry spans |
| `engine.reset()` | method | Same as `mockmesh.reset()` (also clears the journal) |

### Pre-seeding data via `engine.storage`

```python
engine = mockmesh.initialize()

# S3
engine.storage.s3_put("my-bucket", "config.json", b'{"key": "value"}', "application/json")

# DynamoDB
engine.storage.dynamo_put("Users", {"id": {"S": "u-1"}, "name": {"S": "Alice"}})

# SQS
engine.storage.sqs_enqueue("MyQueue", "msg-1", '{"event": "order.created"}')

# Cosmos DB
engine.storage.cosmos_upsert("profiles", {"id": "u-1", "name": "Alice"})

# MongoDB
engine.storage.mongo_insert("mydb", "users", "u-1", {"name": "Alice", "age": 30})

# Redis (strings, dict -> hash, list, set; optional ttl in seconds)
engine.storage.redis_set(0, "session:u-1", {"token": "abc123"})
engine.storage.redis_set(0, "feature-flag", "on", ttl=60)

# SSM Parameter Store
engine.storage.ssm_put("/app/db-host", "localhost")

# Secrets Manager
engine.storage.secret_put("prod/db-creds", '{"user":"admin","pass":"secret"}')
```

---

## Inspecting calls

Every intercepted call -- HTTP, AWS, Azure, GCP (REST and gRPC), Kafka, RabbitMQ, SQL, MongoDB, Redis and your own plugins -- is recorded in `engine.calls` (also `mockmesh.calls()`), so tests can assert on what the application *did*:

```python
def test_checkout(mockmesh):
    checkout(order_id="o-1")

    assert mockmesh.calls.count(provider="aws", operation="PutItem") == 1
    charge = mockmesh.calls.filter(provider="http", method="POST", host="api.stripe.com")[0]
    assert charge.status == 200 and charge.source == "rule"
    assert mockmesh.calls.filter(source="generic") == []   # nothing went unanswered
```

Each `CallRecord` has `provider`, `operation`, `service`, `target` (bucket, table, URL, topic …), `source`, `status`, `error`, `duration_ms`, `params` and `fields`. Polls that return nothing -- an idle Kafka `poll()`, an empty RabbitMQ `basic_get`, a Pub/Sub streaming pull waiting for messages -- are not recorded, so consumer loops don't flood the journal, logs or traces. `filter()` accepts any of them (and any match field such as `method` or `host`); string values may be globs. `source` tells you who answered:

| `source` | Answered by |
|---|---|
| `handler` | a `register_handler` function |
| `rule` | a rule from your config file / responses folder |
| `state` / `emulator` | the stateful emulator (data your code wrote earlier) |
| `default` / `default-rule` | MockMesh's built-in sample responses |
| `generic` | nothing configured -- the generic fallback answer |
| `passthrough` | the real service (`fallback_mode="passthrough"`) |
| `recorded` | the real service, saved to the recording file |
| `fault` | an injected fault |

For readable failures, assert directly on the journal; the error lists the recent calls:

```python
mockmesh.calls.assert_called(provider="aws", operation="SendMessage", times=1)
mockmesh.calls.assert_called(operation="PutObject", params={"Bucket": "reports"})  # dicts match as subsets
mockmesh.calls.assert_not_called(provider="http", host="api.stripe.com")
```

### OpenTelemetry

With `opentelemetry-api` installed (`pip install "mockmesh[otel]"`), every call is also exported as a span through your configured `TracerProvider` -- so mocked calls show up next to your application's spans in Jaeger, Grafana Tempo, Honeycomb, Datadog or any OTLP backend. Spans follow the semantic conventions (`http.*`, `rpc.*`, `db.*`, `messaging.*`) plus `mockmesh.provider`, `mockmesh.operation` and `mockmesh.source`:

```python
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
mockmesh.initialize(telemetry=provider)          # or rely on the global provider
mockmesh.initialize(telemetry=False)             # opt out
mockmesh.initialize(capture_payloads=True)       # include request/response bodies
```

---

## Fallback Modes

Control what happens when a mock **fails** (an emulator raises):

```python
# "mock" (default) -- return a safe generic response, never block
mockmesh.initialize(fallback_mode="mock")

# "error" -- raise InterceptError so a broken mock fails the test
mockmesh.initialize(fallback_mode="error")

# "passthrough" -- call the real service (useful for hybrid staging)
mockmesh.initialize(fallback_mode="passthrough")
```

An operation MockMesh has no emulator, default or rule for is not a failure: it gets a generic answer in every mode. To catch those in tests, assert `mockmesh.calls().filter(source="generic") == []`.

### Per-provider overrides

```python
engine = mockmesh.initialize(fallback_mode="mock")

# Let HTTP calls hit real APIs, mock everything else
engine.fallback_config.provider_overrides["http"] = "passthrough"

# Fail loudly if an AWS mock breaks
engine.fallback_config.provider_overrides["aws"] = "error"
```

### Error callback

```python
mockmesh.initialize(
    fallback_mode="mock",
    on_intercept_error=lambda provider, operation, exc:
        print(f"[MockMesh] {provider}/{operation} failed: {exc}"),
)
```

### Strict mode

By default MockMesh is lenient: a missing S3 object reads as empty, an operation without an emulator gets a generic answer. `strict=True` (or `strict=["aws", "gcp"]`) makes tests fail where production would: unknown operations raise `mockmesh.UnknownOperationError`, emulator failures raise `InterceptError`, and missing data gets the real error (`NoSuchKey`, `ResourceNotFoundException`, `QueueDoesNotExist`, SNS `NotFound`, GCS / Secret Manager 404, Azure `BlobNotFound`).

---

## Fault Injection

Test retries, timeouts and error handling by making calls slow or fail -- for any provider:

```python
# The first two GetObject calls are throttled, the third succeeds
mockmesh.inject_fault("aws", "s3.GetObject", status=503, times=2,
                      body={"Error": {"Code": "SlowDown", "Message": "Reduce your request rate."}})
mockmesh.inject_fault("http", "GET https://api.example.com/*", status=429, rate=0.2, seed=1)  # 20 %, reproducible
mockmesh.inject_fault("http", "POST https://api.stripe.com/*", delay_ms=800)                   # latency only
mockmesh.inject_fault("redis", "GET:session:*", exception="redis.exceptions.ConnectionError")
fault = mockmesh.inject_fault("sql", "INSERT*", exception=psycopg2.OperationalError("server closed"), after=3)
fault.injected  # how many calls it failed; fault.remove() / mockmesh.clear_faults()
```

`status` / `body` / `headers` become the client's native error (boto3 `ClientError`, `requests` status, Azure `HttpResponseError`, Google `api_core` exceptions over REST and gRPC); `exception` is raised as-is. `after` lets the first N calls through, `rate` is a probability, `times` caps the number of faults. Client-side retry policies behave as in production for the Azure and Google SDKs (a single injected 503 is retried away by azure-core); boto3 calls see each fault directly, without botocore's automatic retries. In a rules file, add a `"fault"` key to a rule:

```json
{"http": {"rules": [
  {"match": {"url": "https://api.example.com/flaky"}, "fault": {"times": 1},
   "response": {"status": 503}},
  {"match": {"url": "https://api.example.com/slow"}, "fault": {"delay_ms": 250}}
]}}
```

## Record and Replay

Point `record=` at a rules file and run your code against the real services once. Every HTTP, Azure, GCP (REST) and AWS call that no rule answers goes to the real service and its response is saved as a rule; later runs replay the file -- no network needed, also with `config_path=` and `persist=False` in CI:

```python
mockmesh.initialize(record="tests/recorded/checkout.json")   # first run: real calls, saved
mockmesh.initialize(record="tests/recorded/checkout.json")   # later runs: answered from the file
```

The file is ordinary, validated rules (`mockmesh validate`), so you can edit it. Credentials never land in it: token endpoints, Key Vault secrets, Secret Manager `:access`, STS and Secrets Manager reads always go to the real service and are not saved, and `Set-Cookie` / auth headers are dropped. Binary bodies are stored as `body_base64`. gRPC calls are not recorded.

---

## Custom Response Overrides

### JSON config file

Create a JSON file to control exactly what MockMesh returns:

```json
{
  "http": {
    "rules": [
      {
        "match": { "url_contains": "stripe.com", "method": "POST" },
        "response": {
          "status": 200,
          "body": { "id": "pi_test_001", "status": "succeeded", "amount": 4999 }
        }
      },
      {
        "match": { "url": "https://api.sendgrid.com/v3/mail/send", "method": "POST" },
        "response": { "status": 202, "body": null }
      }
    ]
  },
  "aws": {
    "rules": [
      {
        "match": { "service": "secretsmanager", "operation": "GetSecretValue" },
        "response": {
          "status": 200,
          "body": {
            "SecretString": "{\"db_host\":\"localhost\",\"api_key\":\"sk-test-123\"}"
          }
        }
      }
    ]
  },
  "kafka": {
    "rules": [
      {
        "match": { "topic": "order-events" },
        "response": {
          "produce": { "error": null, "offset": 42 },
          "consume": { "value": "{\"order_id\":\"ORD-001\"}" }
        }
      }
    ]
  }
}
```

```python
mockmesh.initialize(config_path="test_overrides.json")
```

Rules are evaluated top-to-bottom, first match wins, and your rules always beat the built-in defaults. Every `match` value may be a glob (`"Get*"`, `"https://api.example.com/*"`); `url_contains` matches a substring and `method` is case-insensitive. Each provider exposes these match fields:

| Section | Match fields |
|---|---|
| `http` | `url`, `url_contains`, `method`, `host`, `path` |
| `aws` | `service`, `operation` |
| `azure` | HTTP fields, plus `service`, `operation`, `entity` (Service Bus queue / Event Hub) |
| `gcp` | HTTP fields, plus `service`, `operation` |
| `kafka` | `topic`, `operation` (`produce` / `consume`), `group` |
| `rabbitmq` | `queue`, `exchange`, `routing_key` |
| `sql` | `statement`, `operation` (verb), `database`, `driver` |
| `mongodb` | `operation`, `database`, `collection` |
| `redis` | `operation`, `key`, `db` |

`http` URL rules also apply to Azure and GCP hosts, so one rule can stub any endpoint. For `sql`, `mongodb` and `redis` rules, `response.body` is the result (rows, documents, the command's return value).

For Kafka and RabbitMQ, a `consume` response in **your** rules is what every read of that topic/queue returns. Without one, consumers receive the messages your code actually produced; the built-in sample message is only used for topics/queues that never received anything.

### Validation

Rules files are checked when the engine starts. Typos no longer fail silently -- every problem is reported at once as `mockmesh.ConfigError`:

```
mockmesh.ConfigError: Invalid MockMesh configuration:
  - rules.json: http.rules[0]: unknown key 'macth' (did you mean 'match'?)
  - rules.json: http.rules[1].match: unknown field 'metod' (did you mean 'method'?)
  - rules.json: htpp: unknown section 'htpp' (did you mean 'http'?)
```

Check files without starting anything -- e.g. in CI or a pre-commit hook -- with `mockmesh validate rules.json` (or `python -m mockmesh validate …`, or `mockmesh.validate_config(path)` from Python).

### Folder-based overrides

Drop provider-specific JSON files into a folder:

```
fixtures/
├── aws.json
├── azure.json
├── http.json
└── streaming.json     # {"kafka": {"rules": [...]}, "rabbitmq": {"rules": [...]}}
```

```python
mockmesh.initialize(responses_path="fixtures/")
```

Or place them in `.mockmesh/` at your project root -- they're picked up automatically with no arguments.

---

## Supported Providers

### Cloud

| Provider | Key Services | Operations |
|---|---|---|
| **AWS** | S3, DynamoDB, SQS, SNS, Lambda, ECS, EKS, ECR, ElastiCache, SecretsManager, SSM, STS, IAM, CloudWatch, EventBridge, Kinesis, RDS/Aurora | 290+ |
| **Azure** | Blob, Cosmos DB, Service Bus, Key Vault, Event Hubs, Storage Queue, Table Storage, App Configuration, SQL, Redis, AKS, ACI | 80+ |
| **GCP** | GCS, Pub/Sub, Secret Manager, Firestore, BigQuery, Spanner, GKE, Cloud Run | 40+ |

The **real SDK clients** talk to MockMesh: Azure SDK requests are answered by wire-accurate emulators (blob ranges, block lists, metadata and listings; queue visibility and pop receipts; OData table filters; App Configuration labels and locks), so `ItemPaged`, typed exceptions (`ResourceNotFoundError`, `ResourceExistsError`) and paging behave like the real services. Any azure-identity credential works, including `DefaultAzureCredential` and `ClientSecretCredential`. Service Bus clients (with a credential or a connection string) get queues, topics and subscriptions, settlement, dead-lettering and scheduling. `google-cloud-storage` uploads (multipart and resumable), downloads, copies and listings are stored and checksummed; Secret Manager enforces version states. `google-cloud-*` clients that use **gRPC** (Pub/Sub, Secret Manager …) -- sync and `*AsyncClient` -- are answered by the same emulators as their REST APIs, including Pub/Sub's streaming `subscriber.subscribe()`. Pub/Sub delivers every message to every subscription, once, until it is acknowledged; `message.nack()` redelivers it. No credentials are needed: without Application Default Credentials, Google clients get anonymous ones.

The `azure.*.aio` clients work too. Event Hubs consumers support the callback API (`receive` / `receive_batch` with `on_event`, `starting_position`, per-consumer-group checkpoints via `partition_context.update_checkpoint()`); `ServiceBusAdministrationClient` (sync and aio) manages queues, topics, subscriptions and rules, and subscriptions only receive messages their `SqlRuleFilter` / `CorrelationRuleFilter` rules accept. On AWS, SNS fans out to subscribed SQS queues (filter policies on attributes or body, raw delivery or the JSON envelope), EventBridge rules route `PutEvents` to SQS, SNS and Kinesis targets, and Kinesis streams keep records per shard with all shard-iterator types.

### Databases

| Provider | Drivers |
|---|---|
| **Direct SQL** | `psycopg2`, `psycopg3` (sync and `AsyncConnection`), `pymysql`, `mysql-connector`, `asyncpg`, `aiomysql` (connections and pools) -- executed on SQLite (joins, aggregates, `RETURNING`, constraints, transactions with `commit` / `rollback` / savepoints, dict rows), with Postgres/MySQL syntax and parameter styles translated |
| **MongoDB** | `pymongo` (sync and `AsyncMongoClient`), `motor` -- queries with dotted paths, arrays and all common operators, update operators (`$push`, `$addToSet`, `$pull`, positional `$` …), upserts, `find_one_and_*`, `bulk_write`, unique indexes, aggregation (`$group`, `$unwind`, `$lookup`, expressions …); `ObjectId` and dates survive restarts |
| **Redis** | `redis-py` and `redis.asyncio` -- strings, hashes, lists, sets, expiring keys, pipelines, `decode_responses`, `from_url`, multiple databases |
| **AWS RDS/Aurora** | 47 operations -- MySQL, PostgreSQL, MariaDB, Oracle, SQL Server, Aurora, Serverless v2 |

### Messaging & HTTP

| Provider | Libraries |
|---|---|
| **Kafka** | `confluent-kafka`, `kafka-python` -- produce/consume round-trips with per-`group.id` offsets |
| **RabbitMQ** | `pika` BlockingConnection -- direct/fanout/topic exchanges, `basic_get`, `basic_consume`, ack/nack |
| **HTTP** | Any URL via `requests`, `httpx` (sync and async), `aiohttp`, `urllib3` and `urllib` / `http.client` |

---

## Usage Examples

### DynamoDB write and read

```python
import mockmesh
mockmesh.initialize()

import boto3

ddb = boto3.client("dynamodb", region_name="us-east-1")
ddb.put_item(
    TableName="Users",
    Item={"id": {"S": "u-1"}, "name": {"S": "Alice"}, "age": {"N": "30"}}
)
resp = ddb.get_item(TableName="Users", Key={"id": {"S": "u-1"}})
print(resp["Item"]["name"]["S"])   # "Alice"
```

### SQS round-trip

```python
import mockmesh, boto3, json
mockmesh.initialize()

sqs = boto3.client("sqs", region_name="us-east-1")
sqs.send_message(
    QueueUrl="https://sqs.us-east-1.amazonaws.com/123/MyQueue",
    MessageBody='{"order": 1}'
)
resp = sqs.receive_message(QueueUrl="https://sqs.us-east-1.amazonaws.com/123/MyQueue")
print(json.loads(resp["Messages"][0]["Body"]))   # {"order": 1}
```

### Azure Cosmos DB

```python
import mockmesh
mockmesh.initialize()

from azure.cosmos import CosmosClient

client = CosmosClient("https://mock.documents.azure.com:443/", credential="mock==")
container = client.get_database_client("mydb").get_container_client("items")
container.upsert_item({"id": "item-1", "name": "Widget", "price": 29.99})
item = container.read_item("item-1", partition_key="item-1")
print(item["name"])   # "Widget"
```

### MongoDB

```python
import mockmesh
mockmesh.initialize()

import pymongo

client = pymongo.MongoClient("mongodb://localhost:27017")
coll = client["mydb"]["users"]
coll.insert_one({"name": "Alice", "age": 30})
doc = coll.find_one({"name": "Alice"})
print(doc["age"])   # 30
```

### Redis

```python
import mockmesh
mockmesh.initialize()

import redis

r = redis.Redis(host="localhost", port=6379, db=0)
r.set("session:u-1", "token-abc")
print(r.get("session:u-1"))   # b"token-abc"

r.hset("user:u-1", mapping={"name": "Alice", "plan": "pro"})
print(r.hget("user:u-1", "plan"))   # b"pro"
```

### Direct SQL (psycopg2)

```python
import mockmesh
mockmesh.initialize()

import psycopg2

conn = psycopg2.connect(host="localhost", database="app", user="admin")
cur = conn.cursor()
cur.execute("CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT, email TEXT)")
cur.execute("INSERT INTO users (name, email) VALUES (%s, %s)", ("Alice", "alice@co.io"))
conn.commit()

cur.execute("SELECT name FROM users WHERE name LIKE %s", ("Ali%",))
print(cur.fetchone()[0])   # "Alice"
```

Statements SQLite cannot run are logged and answered with an empty result (with `fallback_mode="error"` they raise the driver's `ProgrammingError`); constraint violations raise the driver's `IntegrityError`, as a real database would.

### Kafka

```python
import mockmesh, json
mockmesh.initialize()

from confluent_kafka import Producer, Consumer

producer = Producer({"bootstrap.servers": "localhost:9092"})
producer.produce("events", value=json.dumps({"type": "signup"}).encode())
producer.flush()

consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "billing"})
consumer.subscribe(["events"])
print(json.loads(consumer.poll(1.0).value()))   # {"type": "signup"}
```

### Multi-service workflow

```python
import mockmesh, boto3, requests, json
mockmesh.initialize()

# HTTP call to Stripe
r = requests.post("https://api.stripe.com/v1/charges", json={"amount": 4999})
charge = r.json()

# Write to DynamoDB
ddb = boto3.client("dynamodb", region_name="us-east-1")
ddb.put_item(TableName="charges", Item={
    "id": {"S": charge["id"]}, "amount": {"N": "4999"}, "status": {"S": "succeeded"}
})

# Queue a notification
sqs = boto3.client("sqs", region_name="us-east-1")
sqs.send_message(
    QueueUrl="https://sqs.us-east-1.amazonaws.com/123/receipts",
    MessageBody=json.dumps({"charge_id": charge["id"]})
)
```

---

## Using with pytest

Installing MockMesh registers a `mockmesh` fixture. Each test gets a fresh engine with a temporary workspace, so tests never see each other's data:

```python
import boto3

def test_upload(mockmesh):
    boto3.client("s3").put_object(Bucket="b", Key="k", Body=b"data")
    assert mockmesh.storage.s3_get("b", "k")["Body"] == b"data"
```

Pass engine options with a marker -- per test, or per module via `pytestmark`:

```python
import pytest

pytestmark = pytest.mark.mockmesh(providers=["aws", "http"], fallback_mode="error")

def test_strict(mockmesh):
    ...
```

If you prefer one engine for the whole session, start it yourself in `conftest.py`; the fixture then reuses it and calls `reset()` after every test:

```python
# conftest.py
import mockmesh

def pytest_configure(config):
    mockmesh.initialize(persist=False, fallback_mode="error")
```

---

## Auto-Detection

MockMesh automatically detects which service libraries are installed and only activates the relevant interceptors. No configuration needed.

| Installed Package | Interceptor Activated |
|---|---|
| `botocore` | AWS (S3, DynamoDB, SQS, etc.) |
| `azure.core` | Azure (Blob, Cosmos, Key Vault, etc.) |
| *(always)* | HTTP + GCP -- they need no SDK (the GCP mock works even if you exclude `http` via `providers=`) |
| `confluent_kafka` or `kafka` | Kafka |
| `pika` | RabbitMQ |
| `psycopg2`, `pymysql`, `mysql.connector`, `asyncpg`, `aiomysql` | Direct SQL |
| `pymongo` | MongoDB |
| `redis` | Redis |

Check what's active:

```python
engine = mockmesh.initialize()
print(engine.active_providers)   # ["http", "aws", "azure", "kafka", "mongodb", "redis"]
```

---

## Error Types

```python
from mockmesh import MockMeshError, ConfigError, InterceptError, UnknownOperationError, AwsServiceError

# MockMeshError      -- base exception for all MockMesh errors
# ConfigError        -- invalid rules/configuration; .problems lists every issue (also a ValueError)
# InterceptError     -- raised when an interceptor or custom handler fails (in "error" fallback mode)
#   .provider        -- e.g. "aws"
#   .operation       -- e.g. "GetObject"
#   .cause           -- the original exception
# UnknownOperationError -- raised for unrecognized operations
# ServiceError       -- raise it from a custom handler to answer with an error (not a handler failure)
# AwsServiceError    -- raise it from a custom handler to return a modeled AWS error;
#                       boto3 raises the matching ClientError (e.g. s3.exceptions.NoSuchKey)
```

---

## Logging

By default, MockMesh logs to `.mockmesh/logs/mockmesh.log` in JSON format at `INFO` level -- one line per intercepted call with its provider, operation, source, status and duration. Nothing goes to stdout. Use `log_level=logging.DEBUG` for internals.

```python
# Enable console output for debugging
mockmesh.initialize(console_log=True)

# Human-readable console output instead of JSON
mockmesh.initialize(console_log=True, json_console=False)
```

---

## Built-in Default Configuration (`_config`)

Every built-in default JSON file includes a standardized `_config` section that centralizes provider-specific values like account IDs, regions, and project IDs. These values are referenced throughout response bodies using `{_config.xxx}` placeholders, which are resolved automatically at load time.

```json
{
  "_meta": { "provider": "aws", "version": "1.0.0", "format": "map" },
  "_config": {
    "account_id": "123456789012",
    "region": "us-east-1",
    "mock_uuid": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    "rds": { ... }
  },
  "s3": {
    "GetObject": {
      "ETag": "\"mock-etag\"",
      "BucketArn": "arn:aws:s3:::{_config.account_id}:my-bucket"
    }
  }
}
```

### Provider `_config` sections

| Provider | Key Config Values |
|---|---|
| **AWS** | `account_id`, `region`, `mock_uuid`, `rds` (engine templates) |
| **Azure** | `region`, `subscription_id`, `resource_group`, `vault_host`, `auth` (IMDS/token) |
| **GCP** | `project_id`, `project_id_auth`, `project_number`, `auth` (metadata/OAuth2) |
| **SQL** | `connection` (`default_database`, `default_host`, `autocommit`) |
| **NoSQL** | `default_database` |
| **HTTP** | `{}` (reserved) |
| **Streaming** | `{}` (reserved) |

When you provide folder-based overrides (`responses_path`), you can include your own `_config` section to override default values. For example, to change the AWS account ID and region across all responses:

```json
{
  "_config": {
    "account_id": "999888777666",
    "region": "eu-west-1"
  }
}
```

---

## How it works

```
 boto3 ─┐   requests/httpx/urllib3/urllib ─┐   grpc ─┐   pymongo/redis/psycopg2/kafka/pika ─┐
        ▼                                  ▼         ▼                                       ▼
   AWS adapter                  universal HTTP layer   gRPC→REST            client adapters
        └──────────────┬───────────────────┴──────────┴───────────────────────┘
                       ▼  Call(provider, operation, target, fields …)
               1. custom handler  →  2. your rules  →  3. emulator (state → defaults → generic)
                       │  on failure: on_intercept_error, then fallback mode
                       ▼
               recorder: call journal · log line · OpenTelemetry span
```

Adapters only translate between a client library and a `Call`; handler lookup, rule matching, fallbacks and recording happen once, in the shared pipeline. That is why every provider supports the same features.

State lives in `.mockmesh/` as human-readable JSON (one file per collection) and SQLite. Writes are atomic and guarded by file locks, so parallel test processes (`pytest -n`, multiprocessing) can share a workspace without losing data.

---

## Extending MockMesh

**Your own provider** -- subclass `BasePlugin`, declare the fields your rules match on, and answer through `intercept()`. Handlers, rules (with validation), fallbacks, the journal and telemetry come for free:

```python
from mockmesh import Call
from mockmesh.plugins.base import BasePlugin

class BillingPlugin(BasePlugin):
    name = "billing"
    rule_fields = frozenset({"account"})        # {"billing": {"rules": [{"match": {"account": "vip-*"}, ...}]}}

    def patch(self):
        import billing_sdk
        plugin = self

        def charge(client, account, amount):           # replaces billing_sdk.Client.charge
            call = Call(provider="billing", operation="charge", target=account, fields={"account": account})
            return plugin.intercept("charge", lambda: {"status": "charged", "amount": amount},
                                    call=call, from_rule=lambda rule: rule.body)

        self._patches.patch(billing_sdk.Client, "charge", charge)   # restored on shutdown

mockmesh.register_plugin(BillingPlugin())
```

**More AWS / Azure services** -- plug an emulator into the built-in adapters:

```python
from mockmesh.interceptors.aws.plugin import register_service

def firehose(storage, request, operation, params):
    if operation == "PutRecord":
        return {"RecordId": "record-1", "Encrypted": False}
    return None                                   # fall back to the built-in defaults

register_service("firehose", firehose)
```

`mockmesh.interceptors.azure.plugin.register_service(name, emulator)` does the same for Azure HTTP services.

---

## License

BSL-1.1 (Business Source License) -- free for non-commercial use, commercial license required for production. See [LICENSE](https://github.com/noctivant/mockmesh/blob/main/LICENSE) for details.
