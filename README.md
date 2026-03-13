# MockMesh

> **Run your application locally without touching external services – no `if ENV == local` required.**

MockMesh is a Python library that intercepts outbound calls to AWS, Azure, Kafka, RabbitMQ, and any HTTP endpoint, returning configurable mock responses automatically. Your application code stays completely clean.

---

## The Problem

```python
# Without MockMesh – conditional logic pollutes production code
import boto3, os

def get_secret(name):
    if os.getenv("ENV") == "local":
        return {"username": "dev", "password": "dev"}   # hardcoded
    client = boto3.client("secretsmanager")
    return json.loads(client.get_secret_value(SecretId=name)["SecretString"])
```

## The Solution

```python
# With MockMesh – one line, then your code runs identically everywhere
import mockmesh
mockmesh.initialize()

import boto3, json

def get_secret(name):   # no conditional – works locally AND in production
    client = boto3.client("secretsmanager")
    return json.loads(client.get_secret_value(SecretId=name)["SecretString"])
```

---

## Features

| Feature | Details |
|---|---|
| **Zero application changes** | No `if ENV == local` guards needed |
| **HTTP / HTTPS** | Intercepts `requests`, `urllib`, and any SDK that uses them |
| **AWS (boto3)** | 17 services, 240+ operations via botocore transport patch — no credentials required |
| **Azure SDK** | Blob, Cosmos DB, Service Bus, Key Vault, SQL, Redis, AKS, ACI via azure-core transport patch |
| **Kafka** | confluent-kafka and kafka-python producers/consumers |
| **RabbitMQ** | pika BlockingConnection, channels, publish/consume |
| **Unified config file** | One `custom_overrides.json` controls HTTP rules, AWS per-op overrides, Kafka topics, and RabbitMQ queues |
| **Folder-based overrides** | Drop `aws.json`, `azure.json` etc. into any folder and pass `responses_path=` — or let MockMesh auto-detect `.mockmesh/` |
| **Local persistence** | S3, DynamoDB, SQS, Cosmos DB, Service Bus, Key Vault backed by local SQLite/filesystem |
| **Structured logging** | JSON log lines written to `.mockmesh/logs/mockmesh.log` — nothing on stdout by default |
| **Dynamic callbacks** | Register Python callables for request-specific responses |
| **Plugin system** | Add support for any service in ~50 lines |

---

## Quick Start

```python
import mockmesh

engine = mockmesh.initialize()

import boto3, requests
s3 = boto3.client("s3", region_name="us-east-1")
s3.put_object(Bucket="my-bucket", Key="hello.txt", Body=b"Hello World")

r = requests.get("https://api.example.com/data")
print(r.json())  # -> {"mocked": True}

mockmesh.shutdown()
```

> **Confirming the right version:** The package version is printed in the sample app header. After upgrading, verify the header shows `mockmesh v1.0.0` before running tests.

---

## Response Override System — Four Tiers

MockMesh resolves every request through four tiers in priority order:

```
Tier 1 (highest)  responses_path folder  ->  explicit folder passed to initialize()
Tier 2            .mockmesh/ auto-detect ->  *.json files at the workspace root
Tier 3            Storage               ->  live data from PutObject / PutItem / Enqueue
Tier 4 (lowest)   Defaults              ->  built-in aws.json / azure.json / kafka.json
```

The first tier that returns a non-empty response wins. See **[CUSTOM_CONFIG.md](CUSTOM_CONFIG.md)** for a complete configuration guide.

---

## All `initialize()` Parameters

```python
engine = mockmesh.initialize(
    # Folder of per-service JSON override files (aws.json, azure.json, …)
    # Priority: responses_path > .mockmesh/ auto-detect > built-in defaults
    responses_path     = "config/overrides/",

    # Unified routing rules file (HTTP URL matches, Kafka topic rules, …)
    config_path        = "custom_overrides.json",

    # Storage
    storage_path       = "./.mockmesh",

    # Logging
    console_log        = False,         # False = file only (default)
    json_console       = True,          # JSON format on console when True
    log_level          = logging.DEBUG,

    # Plugins
    plugins            = None,          # None = all built-ins
)
```

---

## Context Manager

```python
with mockmesh.engine(
    storage_path="./test-workspace",
    responses_path="tests/fixtures/",
) as mm:
    run_my_tests()
    item = mm.storage.s3_get("my-bucket", "config.json")
```

---

## Storage API

```python
engine = mockmesh.initialize()

# S3 / Azure Blob
engine.storage.s3_put("bucket", "key.json", b'{"x":1}', "application/json")
data = engine.storage.s3_get("bucket", "key.json")   # -> {"Body": b'...', ...}

# DynamoDB
engine.storage.dynamo_put("Users", {"id": {"S": "u-1"}, "name": {"S": "Alice"}})
item = engine.storage.dynamo_get("Users", {"id": {"S": "u-1"}})

# SQS
engine.storage.sqs_enqueue("MyQueue", "msg-1", '{"event": "order.created"}')
msg = engine.storage.sqs_dequeue("MyQueue")

# Cosmos DB
engine.storage.cosmos_upsert("products", {"id": "p-1", "name": "Widget"})
item = engine.storage.cosmos_get("products", "p-1")

# Generic NoSQL
engine.storage.nosql.put("config", "app", {"debug": True})
engine.storage.nosql.get("config", "app")
```

---

## Dynamic Handlers

```python
engine.add_dynamic_handler(
    "GET https://users.internal.io/*",
    lambda url, method, **_: {
        "status": 200,
        "body": {"id": url.split("/")[-1], "dynamic": True}
    }
)
```

---

## Supported AWS Services (17 services, 240+ operations)

| Service | Key operations |
|---|---|
| **S3** | GetObject, PutObject, DeleteObject, ListObjectsV2, CreateBucket, Multipart uploads |
| **DynamoDB** | PutItem, GetItem, Query, Scan, BatchWrite, TransactWrite, UpdateItem |
| **SQS** | SendMessage, SendMessageBatch, ReceiveMessage, DeleteMessage, DeleteMessageBatch, PurgeQueue, GetQueueUrl, ListQueues |
| **SNS** | Publish, PublishBatch, Subscribe, CreateTopic |
| **Lambda** | Invoke, CreateFunction, UpdateFunctionCode, PublishVersion, CreateAlias |
| **ECS** | RunTask, CreateService, DescribeClusters, RegisterTaskDefinition |
| **EKS** | CreateCluster, CreateNodegroup, CreateFargateProfile |
| **ECR** | CreateRepository, GetAuthorizationToken, PutImage |
| **RDS** | CreateDBInstance, DescribeDBInstances, CreateDBCluster |
| **ElastiCache** | CreateCacheCluster, CreateReplicationGroup |
| **SecretsManager** | GetSecretValue, CreateSecret, PutSecretValue |
| **SSM** | GetParameter, GetParametersByPath, PutParameter |
| **STS** | GetCallerIdentity, AssumeRole, GetSessionToken |
| **IAM** | CreateRole, AttachRolePolicy, CreateUser |
| **CloudWatch** | PutMetricData, GetMetricData, PutMetricAlarm |
| **CloudWatch Logs** | PutLogEvents, GetLogEvents, FilterLogEvents |
| **EventBridge** | PutEvents, PutRule, PutTargets |

---

## Supported Azure Services

| Service | Backed by |
|---|---|
| **Blob Storage** | Local blob filesystem |
| **Cosmos DB** | Local NoSQL |
| **Service Bus** | Local NoSQL queue semantics |
| **Key Vault** | Local NoSQL |
| **SQL / Redis / AKS / ACI** | Config mock (ARM) |

---

## Logging

```python
mockmesh.initialize(console_log=True)                        # JSON format
mockmesh.initialize(console_log=True, json_console=False)    # human-readable
```

Log file: `.mockmesh/logs/mockmesh.log`

---

## Writing a Custom Plugin

```python
from mockmesh.plugins.base import BasePlugin

class MyServiceInterceptor(BasePlugin):
    name = "myservice"

    def activate(self, config: dict, storage=None, **kwargs) -> None:
        import myservice_sdk
        self._original = myservice_sdk.Client.call
        re = self.response_engine
        def _mock(client_self, method, **kwargs):
            rule = re.resolve_http(url=f"myservice://{method}", method="GET")
            return rule.body or {"mocked": True}
        myservice_sdk.Client.call = _mock
        self._active = True

    def deactivate(self) -> None:
        import myservice_sdk
        myservice_sdk.Client.call = self._original
        self._active = False
```

---

## Running the Sample App

```bash
cd examples
pip install mockmesh boto3 requests azure-storage-blob azure-cosmos \
    azure-servicebus azure-keyvault-secrets azure-identity \
    azure-mgmt-containerservice azure-mgmt-sql azure-mgmt-redis \
    azure-mgmt-containerinstance pika
python sample_app.py
```

---

## Installation

**From PyPI (recommended):**

```bash
pip install mockmesh

# With extras for specific services:
pip install "mockmesh[aws]"
pip install "mockmesh[azure]"
pip install "mockmesh[aws,azure,kafka,rabbitmq]"   # everything
```

**From source:**

```bash
git clone https://github.com/your-org/mockmesh
cd mockmesh
pip install -e ".[dev]"
```

## Upgrading

```bash
pip install --upgrade mockmesh
```

If installing from a local zip, reinstall cleanly and clear cached bytecode:

```bash
pip uninstall mockmesh -y
find /path/to/MockMesh -name "*.pyc" -delete
find /path/to/MockMesh -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
cd /path/to/MockMesh
pip install -e .
```

Verify the header shows `mockmesh v1.0.0` when running `sample_app.py`.

## Publishing to PyPI

```bash
# Install publishing tools
pip install build twine

# Build source + wheel distributions
python -m build

# Upload to TestPyPI first
twine upload --repository testpypi dist/*

# Upload to PyPI
twine upload dist/*
```

For automated releases, configure a `PYPI_API_TOKEN` secret in your CI and use:

```yaml
- name: Publish to PyPI
  uses: pypa/gh-action-pypi-publish@release/v1
  with:
    password: ${{ secrets.PYPI_API_TOKEN }}
```

---

## Project Layout

```
mockmesh/
├── interceptors/
│   ├── loader.py             ← shared JSON loader + override merger
│   ├── responses.py          ← shared AWS + Azure response primitives
│   ├── aws/
│   │   ├── __init__.py       ← re-exports AwsInterceptor
│   │   ├── plugin.py         ← patch, dispatch, tier resolution
│   │   ├── s3.py             ← S3 storage handler + body reader
│   │   ├── dynamo.py         ← DynamoDB storage handler
│   │   ├── sqs.py            ← SQS handler (JSON + form-encoded protocols)
│   │   └── misc.py           ← SSM / SecretsManager / ElastiCache handlers
│   ├── azure/
│   │   ├── __init__.py       ← re-exports AzureInterceptor
│   │   ├── plugin.py         ← patch, URL routing, auth mock
│   │   ├── utils.py          ← shared helpers (_get_body, _enc, _safe_json)
│   │   ├── blob.py           ← Blob Storage handler
│   │   ├── cosmos.py         ← Cosmos DB handler
│   │   ├── keyvault.py       ← Key Vault handler
│   │   └── servicebus.py     ← Service Bus handler + mock AMQP client
│   ├── http.py               ← HTTP / requests interceptor
│   ├── kafka.py              ← Kafka producer/consumer interceptor
│   └── rabbitmq.py           ← RabbitMQ pika interceptor
├── defaults/
│   ├── aws.json              ← built-in AWS response bodies
│   ├── azure.json
│   ├── http.json
│   ├── kafka.json
│   └── rabbitmq.json
├── config/
│   ├── loader.py
│   └── resolver.py
├── core/
│   ├── engine.py
│   ├── logger.py
│   └── registry.py
├── storage/
│   ├── blob.py
│   ├── cache.py
│   ├── manager.py
│   ├── nosql.py
│   └── sql.py
├── response/
│   └── engine.py
└── plugins/
    └── base.py
```

---

## Version History

| Version | Changes |
|---|---|
| **1.0.0** | First stable release. AWS + Azure interceptors reorganised into `interceptors/aws/` and `interceptors/azure/` subpackages. Full storage layer, 17 AWS services, Azure Blob/Cosmos/ServiceBus/KeyVault, SQS JSON protocol, 3-tier config override, structured logging. See [CHANGELOG.md](CHANGELOG.md) for the complete list. |
