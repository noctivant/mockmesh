# MockMesh — Custom Configuration Guide

This guide explains every configuration option in MockMesh, with complete annotated examples for HTTP rules, AWS per-operation overrides, Kafka topic rules, and RabbitMQ queue rules.

---

## Overview: Configuration Tiers

MockMesh resolves every intercepted request through four tiers in priority order:

```
Tier 1  responses_path folder   highest priority  explicit folder you pass to initialize()
Tier 2  .mockmesh/ auto-detect                    *.json files found at the workspace root
Tier 3  Storage layer                             live data written by PutObject / PutItem / Enqueue
Tier 4  Built-in defaults        lowest priority  bundled aws.json / azure.json / kafka.json …
```

The first tier that produces a non-empty response wins. Tier 3 only applies to storage-backed operations (S3, DynamoDB, SQS, Cosmos DB, Key Vault, Service Bus). Tier 4 is the built-in fallback that ensures every operation always returns a valid response shape.

---

## Providing Response Overrides

### Folder-based overrides (recommended)

Place one or more JSON files in a folder, named exactly like the built-in default files.  Only the files you provide are applied; everything else falls back to built-in defaults.

```
my_overrides/
├── aws.json        ← overrides for AWS operations
├── azure.json      ← overrides for Azure operations
├── http.json       ← overrides for HTTP rules
├── kafka.json      ← overrides for Kafka topics
└── rabbitmq.json   ← overrides for RabbitMQ queues
```

**Option A — Pass the folder explicitly:**

```python
mockmesh.initialize(responses_path="my_overrides/")
```

**Option B — Auto-detect via `.mockmesh/`:**

Drop the override files directly into your project's `.mockmesh/` workspace folder.  MockMesh detects any `*.json` files there automatically — no code change needed.

```
project/
└── .mockmesh/
    ├── aws.json        ← picked up automatically
    └── azure.json      ← picked up automatically
```

```python
mockmesh.initialize()   # no arguments needed — .mockmesh/ is found automatically
```

**Priority rule:** explicit `responses_path=` always wins over the auto-detected `.mockmesh/` folder.

### Unified rules file (for HTTP / Kafka / RabbitMQ routing rules)

If you need to define routing *rules* (URL matching, topic matching) rather than just response body shapes, use `config_path`:

```python
mockmesh.initialize(config_path="examples/custom_overrides.json")
```

You can combine both: `config_path` for routing rules, `responses_path` for AWS/Azure body-level overrides.

```python
mockmesh.initialize(
    config_path    = "config/routing_rules.json",
    responses_path = "config/overrides/",
)
```

---

## HTTP Rules

HTTP rules match outbound `requests` / `urllib` calls by URL pattern and HTTP method.

### Rule structure

```json
{
  "http": {
    "rules": [
      {
        "match": {
          "url":          "https://exact.domain.com/path",
          "url_contains": "stripe.com",
          "method":       "POST"
        },
        "response": {
          "status":  200,
          "headers": { "Content-Type": "application/json" },
          "body":    { "key": "value" }
        },
        "description": "Optional human-readable label"
      }
    ]
  }
}
```

### Match criteria

| Field | Type | Description |
|---|---|---|
| `url` | string | Exact URL match or glob pattern. `*` matches any single segment; `*` at the end matches any suffix. |
| `url_contains` | string | Substring match against the full URL. |
| `method` | string | HTTP method (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `*`). Omit for any method. |

**Priority within HTTP rules:** rules are evaluated top to bottom; the first match wins. Put more specific rules (exact URL + method) before broader ones (wildcards).

### Response fields

| Field | Type | Description |
|---|---|---|
| `status` | int | HTTP status code. Default: `200`. |
| `headers` | object | Response headers to include. |
| `body` | object / string / null | Response body. Objects are JSON-serialised. `null` returns an empty body. |

### HTTP examples

```json
{
  "http": {
    "rules": [
      {
        "match": { "url": "https://payments.acme.io/v2/charge", "method": "POST" },
        "response": {
          "status": 200,
          "headers": { "X-Transaction-Id": "txn-001" },
          "body": { "charge_id": "ch_001", "status": "succeeded" }
        }
      },
      {
        "match": { "url_contains": "stripe.com", "method": "POST" },
        "response": {
          "status": 200,
          "body": { "id": "pi_mock_001", "status": "succeeded" }
        }
      },
      {
        "match": { "url": "https://api.acme.io/v1/products/prod-999", "method": "GET" },
        "response": {
          "status": 404,
          "body": { "error": "not_found" }
        }
      },
      {
        "match": { "url": "https://api.acme.io/v1/products*", "method": "GET" },
        "response": {
          "status": 200,
          "body": { "products": [], "total": 0 }
        }
      },
      {
        "match": { "url": "https://notify.acme.io/send", "method": "POST" },
        "response": {
          "status": 200,
          "body": { "delivered": true }
        }
      }
    ]
  }
}
```

---

## AWS Per-Operation Overrides

AWS rules match by `service` name and `operation` name. A matching rule fires for **all** calls to that operation regardless of which specific resource is targeted (any bucket, any table, any queue).

### Rule structure

```json
{
  "aws": {
    "rules": [
      {
        "match": {
          "service":   "s3",
          "operation": "GetObject"
        },
        "response": {
          "status": 200,
          "body":   { "Body": "<base64-encoded-content>", "ContentType": "application/json" }
        },
        "description": "Optional label"
      }
    ]
  }
}
```

### Match criteria

| Field | Values | Description |
|---|---|---|
| `service` | `s3`, `dynamodb`, `sqs`, `sns`, `lambda`, `ssm`, `secretsmanager`, `sts`, `cloudwatch`, `ecs`, `eks`, `ecr`, `rds`, `elasticache`, `iam`, `events`, `logs` | AWS service name (lowercase, matching botocore's `service_name`) |
| `operation` | any botocore operation name | e.g. `GetObject`, `PutItem`, `SendMessage` |

### Service-specific body shapes

Each service has an expected response shape. The table below shows the key fields for the most common operations.

#### S3

| Operation | Required body fields |
|---|---|
| `GetObject` | `Body` (base64 string or empty string), `ContentType`, `ContentLength`, `ETag` |
| `ListObjectsV2` | `Contents` (array of `{Key, Size, ETag, LastModified}`), `KeyCount`, `IsTruncated` |
| `HeadObject` | `ContentLength`, `ContentType`, `ETag`, `LastModified` |
| `PutObject` | `ETag` |
| `CopyObject` | `CopyObjectResult` (`{ETag, LastModified}`) |

For `GetObject`, the `Body` field must be a **base64-encoded string** when you want to return binary or JSON content, because the response goes through `FakeHTTPBody` which botocore reads as a byte stream.

Example — returning `{"env":"prod","debug":false}` from S3 `GetObject`:

```bash
python3 -c "import base64; print(base64.b64encode(b'{\"env\":\"prod\",\"debug\":false}').decode())"
# eyJlbnYiOiJwcm9kIiwiZGVidWciOmZhbHNlfQ==
```

```json
{
  "match": { "service": "s3", "operation": "GetObject" },
  "response": {
    "status": 200,
    "body": {
      "Body":          "eyJlbnYiOiJwcm9kIiwiZGVidWciOmZhbHNlfQ==",
      "ContentType":   "application/json",
      "ContentLength": 27,
      "ETag":          "\"custom-etag-001\""
    }
  }
}
```

#### DynamoDB

| Operation | Required body fields |
|---|---|
| `GetItem` | `Item` (DynamoDB attribute map) |
| `Query` | `Items` (array), `Count`, `ScannedCount` |
| `Scan` | `Items` (array), `Count`, `ScannedCount` |
| `PutItem` | `{}` (empty is fine) |
| `DeleteItem` | `{}` |

DynamoDB attribute maps use typed values: `{"S": "string"}`, `{"N": "123"}`, `{"BOOL": true}`, `{"SS": ["a","b"]}`, `{"L": [...]}`, `{"M": {...}}`.

```json
{
  "match": { "service": "dynamodb", "operation": "GetItem" },
  "response": {
    "status": 200,
    "body": {
      "Item": {
        "id":       { "S": "item-001" },
        "name":     { "S": "Widget" },
        "price":    { "N": "29.99" },
        "active":   { "BOOL": true },
        "tags":     { "SS": ["featured", "popular"] }
      }
    }
  }
}
```

#### SQS

| Operation | Required body fields |
|---|---|
| `ReceiveMessage` | `Messages` (array of `{MessageId, ReceiptHandle, Body, MD5OfBody}`) |
| `SendMessage` | `MessageId`, `MD5OfMessageBody` |
| `SendMessageBatch` | `Successful` (array of `{Id, MessageId, MD5OfMessageBody}`), `Failed` |

```json
{
  "match": { "service": "sqs", "operation": "ReceiveMessage" },
  "response": {
    "status": 200,
    "body": {
      "Messages": [
        {
          "MessageId":     "custom-msg-001",
          "ReceiptHandle": "custom-receipt-001",
          "Body":          "{\"order_id\":\"ORD-001\",\"amount\":99.99}",
          "MD5OfBody":     "mockhash"
        }
      ]
    }
  }
}
```

#### SecretsManager

| Operation | Required body fields |
|---|---|
| `GetSecretValue` | `SecretString` (JSON string), `VersionId`, `ARN` |
| `CreateSecret` | `ARN`, `Name`, `VersionId` |

```json
{
  "match": { "service": "secretsmanager", "operation": "GetSecretValue" },
  "response": {
    "status": 200,
    "body": {
      "SecretString": "{\"db_host\":\"prod.db.internal\",\"db_pass\":\"secret123\",\"api_key\":\"sk-live-abc\"}",
      "VersionId":    "version-001",
      "ARN":          "arn:aws:secretsmanager:us-east-1:123:secret:prod/db"
    }
  }
}
```

#### SSM Parameter Store

```json
{
  "match": { "service": "ssm", "operation": "GetParameter" },
  "response": {
    "status": 200,
    "body": {
      "Parameter": {
        "Name":    "/prod/db_host",
        "Value":   "prod.db.internal",
        "Type":    "String",
        "Version": 5
      }
    }
  }
}
```

#### Lambda

The `Payload` in the Invoke response must be a JSON-encoded string (a string of JSON, not a nested object):

```json
{
  "match": { "service": "lambda", "operation": "Invoke" },
  "response": {
    "status": 200,
    "body": {
      "StatusCode": 200,
      "Payload": "{\"statusCode\":200,\"body\":\"{\\\"processed\\\":true,\\\"order_id\\\":\\\"ORD-001\\\"}\"}"
    }
  }
}
```

#### STS

```json
{
  "match": { "service": "sts", "operation": "AssumeRole" },
  "response": {
    "status": 200,
    "body": {
      "Credentials": {
        "AccessKeyId":     "ASIAMOCK0000000000",
        "SecretAccessKey": "mock/secret/key",
        "SessionToken":    "mock-session-token",
        "Expiration":      "2099-12-31T23:59:59Z"
      },
      "AssumedRoleUser": {
        "AssumedRoleId": "AROAMOCK:session",
        "Arn":           "arn:aws:sts::123456789012:assumed-role/MockRole/session"
      }
    }
  }
}
```

#### CloudWatch

```json
{
  "match": { "service": "cloudwatch", "operation": "GetMetricData" },
  "response": {
    "status": 200,
    "body": {
      "MetricDataResults": [
        {
          "Id":         "m1",
          "Label":      "Requests",
          "Timestamps": ["2024-01-01T00:00:00Z"],
          "Values":     [1523.0],
          "StatusCode": "Complete"
        }
      ],
      "Messages": []
    }
  }
}
```

---

## Kafka Topic Rules

Kafka rules match by topic name. The `match.topic` field is an exact string — there is no wildcard support yet.

### Rule structure

```json
{
  "kafka": {
    "rules": [
      {
        "match": { "topic": "order-events" },
        "produce_response": {
          "error":     null,
          "offset":    100,
          "partition": 0
        },
        "consume_response": {
          "topic":     "order-events",
          "partition": 0,
          "offset":    100,
          "key":       "order-key-001",
          "value":     "{\"order_id\":\"ORD-001\",\"status\":\"confirmed\"}"
        },
        "description": "order-events — confirmed orders"
      }
    ]
  }
}
```

### Fields

| Field | Description |
|---|---|
| `match.topic` | Exact Kafka topic name |
| `produce_response.error` | `null` for success, or an error string |
| `produce_response.offset` | Simulated message offset |
| `produce_response.partition` | Simulated partition number |
| `consume_response.value` | The message body (typically a JSON string) |
| `consume_response.key` | Optional message key |
| `consume_response.offset` / `.partition` | Position metadata |

Rules are evaluated in list order. The first matching topic wins.

### Multiple topics example

```json
{
  "kafka": {
    "rules": [
      {
        "match": { "topic": "order-events" },
        "produce_response": { "error": null, "offset": 100, "partition": 0 },
        "consume_response": {
          "topic": "order-events", "partition": 0, "offset": 100,
          "value": "{\"order_id\":\"ORD-100\",\"status\":\"confirmed\",\"amount\":299.99}"
        }
      },
      {
        "match": { "topic": "user-events" },
        "produce_response": { "error": null, "offset": 42, "partition": 1 },
        "consume_response": {
          "topic": "user-events", "partition": 1, "offset": 42,
          "value": "{\"user_id\":\"u-001\",\"event\":\"signup\",\"plan\":\"pro\"}"
        }
      },
      {
        "match": { "topic": "payment-events" },
        "produce_response": { "error": null, "offset": 7, "partition": 2 },
        "consume_response": {
          "topic": "payment-events", "partition": 2, "offset": 7,
          "value": "{\"payment_id\":\"pay-001\",\"status\":\"captured\",\"amount\":4999}"
        }
      }
    ]
  }
}
```

---

## RabbitMQ Queue Rules

RabbitMQ rules match by queue name and exchange. Use `"*"` for `exchange` to match any exchange.

### Rule structure

```json
{
  "rabbitmq": {
    "rules": [
      {
        "match": {
          "queue":    "order-queue",
          "exchange": "*"
        },
        "publish_response": {
          "delivery_tag": 10
        },
        "consume_response": {
          "body":         "{\"order_id\":\"ORD-001\",\"status\":\"pending\"}",
          "routing_key":  "order-queue",
          "exchange":     "",
          "delivery_tag": 10,
          "redelivered":  false
        },
        "description": "order-queue"
      }
    ]
  }
}
```

### Fields

| Field | Description |
|---|---|
| `match.queue` | Exact queue name |
| `match.exchange` | Exchange name, or `"*"` to match any exchange |
| `publish_response.delivery_tag` | Simulated delivery tag returned on publish |
| `consume_response.body` | Message body (JSON string) |
| `consume_response.routing_key` | Routing key on the consumed message |
| `consume_response.exchange` | Exchange the message was routed through |
| `consume_response.delivery_tag` | Delivery tag for ack/nack |
| `consume_response.redelivered` | `true` if simulating a redelivered message |

### Dead-letter example

```json
{
  "rabbitmq": {
    "rules": [
      {
        "match": { "queue": "order-queue",  "exchange": "*" },
        "publish_response": { "delivery_tag": 10 },
        "consume_response": {
          "body": "{\"order_id\":\"ORD-001\",\"priority\":\"high\"}",
          "routing_key": "order-queue", "exchange": "", "delivery_tag": 10, "redelivered": false
        }
      },
      {
        "match": { "queue": "dead-letter", "exchange": "*" },
        "publish_response": { "delivery_tag": 99 },
        "consume_response": {
          "body": "{\"original_queue\":\"order-queue\",\"reason\":\"max_retries_exceeded\"}",
          "routing_key": "dead-letter", "exchange": "dlx", "delivery_tag": 99, "redelivered": true
        }
      }
    ]
  }
}
```

---

## Complete Unified Config File

The following is a fully annotated `custom_overrides.json` combining all four sections. Copy it as a starting point and remove sections you do not need.

```json
{
  "_comment": "MockMesh custom_overrides.json — pass via mockmesh.initialize(config_path='...')",

  "http": {
    "_comment": "HTTP rules evaluated top-to-bottom; first match wins.",
    "rules": [
      {
        "match": { "url": "https://payments.acme.io/v2/charge", "method": "POST" },
        "response": {
          "status": 200,
          "headers": { "Content-Type": "application/json", "X-Transaction-Id": "txn-001" },
          "body": { "charge_id": "ch_001", "status": "succeeded", "amount": 4999 }
        }
      },
      {
        "match": { "url_contains": "stripe.com", "method": "POST" },
        "response": {
          "status": 200,
          "body": { "id": "pi_mock_001", "object": "payment_intent", "status": "succeeded" }
        }
      },
      {
        "match": { "url": "https://api.acme.io/v1/products*", "method": "GET" },
        "response": {
          "status": 200,
          "body": { "products": [{ "id": "prod-001", "name": "Widget" }], "total": 1 }
        }
      }
    ]
  },

  "aws": {
    "_comment": "Per-operation overrides. Fires for that operation on any resource.",
    "rules": [
      {
        "match": { "service": "s3", "operation": "GetObject" },
        "response": {
          "status": 200,
          "body": {
            "Body":          "eyJlbnYiOiJwcm9kIiwiZGVidWciOmZhbHNlfQ==",
            "ContentType":   "application/json",
            "ContentLength": 27,
            "ETag":          "\"override-etag\""
          }
        },
        "description": "S3 GetObject — returns {\"env\":\"prod\",\"debug\":false}"
      },
      {
        "match": { "service": "dynamodb", "operation": "GetItem" },
        "response": {
          "status": 200,
          "body": {
            "Item": {
              "id":    { "S": "override-001" },
              "name":  { "S": "Override Item" },
              "price": { "N": "49.99" }
            }
          }
        }
      },
      {
        "match": { "service": "secretsmanager", "operation": "GetSecretValue" },
        "response": {
          "status": 200,
          "body": {
            "SecretString": "{\"db_host\":\"prod.db.internal\",\"api_key\":\"sk-live-abc\"}",
            "VersionId":    "v-001",
            "ARN":          "arn:aws:secretsmanager:us-east-1:123:secret:prod/db"
          }
        }
      },
      {
        "match": { "service": "sqs", "operation": "ReceiveMessage" },
        "response": {
          "status": 200,
          "body": {
            "Messages": [{
              "MessageId":     "override-msg-001",
              "ReceiptHandle": "override-receipt-001",
              "Body":          "{\"order_id\":\"ORD-OVERRIDE-001\",\"amount\":149.99}",
              "MD5OfBody":     "mockhash"
            }]
          }
        }
      }
    ]
  },

  "kafka": {
    "_comment": "Per-topic overrides. List specific topics first.",
    "rules": [
      {
        "match": { "topic": "order-events" },
        "produce_response": { "error": null, "offset": 100, "partition": 0 },
        "consume_response": {
          "topic": "order-events", "partition": 0, "offset": 100,
          "key": "order-key-001",
          "value": "{\"order_id\":\"ORD-100\",\"status\":\"confirmed\",\"amount\":299.99}"
        }
      }
    ]
  },

  "rabbitmq": {
    "_comment": "Per-queue overrides.",
    "rules": [
      {
        "match": { "queue": "order-queue", "exchange": "*" },
        "publish_response": { "delivery_tag": 10 },
        "consume_response": {
          "body": "{\"order_id\":\"ORD-RMQ-001\",\"status\":\"pending\"}",
          "routing_key": "order-queue", "exchange": "", "delivery_tag": 10, "redelivered": false
        }
      }
    ]
  }
}
```

---

## Hot-Swapping Config at Runtime

If you need to change the active config mid-run (e.g. to test different response scenarios in the same process), swap the resolver on the response engine directly:

```python
from mockmesh.config.loader import ConfigLoader

engine = mockmesh.initialize()

# Save the original resolver
original_resolver = engine.response_engine._resolver

# Load a different config
engine.response_engine.load(
    ConfigLoader(user_config_path="tests/fixtures/error_scenario.json").load()
)

try:
    run_error_scenario_tests()
finally:
    # Restore the original
    engine.response_engine.load(original_resolver)
```

This is the pattern used by `demo_http_custom_json()` and `demo_aws_custom_json()` in `sample_app.py`.

---

## Generating Base64 Body Values (S3 GetObject)

S3's `GetObject` response wraps the object body in a streaming byte stream. When you provide a custom body in your override, the `Body` field must be a base64-encoded string:

```python
import base64, json

payload = {"env": "prod", "debug": False, "version": "3.1"}
encoded = base64.b64encode(json.dumps(payload).encode()).decode()
print(encoded)
# eyJlbnYiOiJwcm9kIiwiZGVidWciOiBmYWxzZSwgInZlcnNpb24iOiAiMy4xIn0=
```

In the consuming code, decode it back:

```python
import base64, json
resp = s3.get_object(Bucket="any", Key="any")
body = resp.get("Body", b"")
if isinstance(body, str):
    body = base64.b64decode(body)
data = json.loads(body)
```

---

## Tips

**Rule ordering matters for HTTP.** Rules are evaluated top-to-bottom and the first match wins. Always put exact URL rules before `url_contains` rules, and `url_contains` before wildcards.

**AWS rules are operation-scoped.** A rule for `dynamodb/GetItem` fires for every GetItem call regardless of table name. If you need table-specific behaviour, use the storage tier instead (write items with `engine.storage.dynamo_put()` before your test).

**Kafka and RabbitMQ rules are prepended.** When you provide an override file, your rules are inserted at the front of the list. The first matching topic/queue wins, so your overrides always take priority over the built-in defaults.

**Per-service files vs unified file.** Use `responses_path=` to point at a folder of per-service JSON files. Use `config_path=` for routing rules (HTTP URL matches, Kafka topics). Both can be used together.
