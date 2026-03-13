# Changelog

All notable changes to MockMesh are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

---

## [1.0.0] — 2025-03-13

First stable release. Covers everything built across the pre-release development
cycle, from the initial HTTP/AWS/Azure prototype through the full storage layer,
Azure expansion, and all bug-fix iterations.

### Added

#### Core engine & plugin system
- `mockmesh.initialize()` — one-call setup; returns `MockMeshEngine`
- `mockmesh.engine()` — context-manager variant for scoped test runs
- `mockmesh.shutdown()` — clean teardown with storage flush
- Singleton guard in `initialize()`: safe to call multiple times in same process
- `BasePlugin` ABC with `activate()` / `deactivate()` lifecycle hooks
- `PluginRegistry` — auto-discovers and loads all built-in interceptors
- Dynamic callback registration via `engine.add_dynamic_handler()`

#### Three-tier response resolution
- **Tier 1 — `responses_path` folder**: explicit folder with `aws.json`, `azure.json`, etc. passed to `initialize()`
- **Tier 2 — `.mockmesh/` auto-detect**: override files placed in the workspace root, picked up automatically
- **Tier 2 — Storage**: live data written by `PutObject`, `PutItem`, `Enqueue`, etc.
- **Tier 3 — Defaults**: built-in `aws.json` / `azure.json` / `kafka.json` / `rabbitmq.json`
- Runtime hot-swap via `engine.response_engine.load(resolver)` — no restart needed
- `merge_override()` in `interceptors/loader.py` for deep-merging per-service overrides on top of defaults

#### HTTP interceptor (`interceptors/http.py`)
- Patches `urllib.request.urlopen` and `requests.Session.send` at transport level
- URL matching: exact, glob (`*`), `url_contains` substring
- Method filtering: exact or wildcard `*`
- Custom status codes and response headers per rule
- Rules evaluated top-to-bottom; first match wins

#### AWS interceptor (`interceptors/aws/`)
- Transport-level patch of `botocore.endpoint.Endpoint.make_request` — no credentials needed
- 17 services, 240+ operations covered via built-in `aws.json` defaults
- Full storage-backed implementations for:
  - **S3**: `PutObject`, `GetObject`, `DeleteObject`, `HeadObject`, `CopyObject`, `ListObjectsV2`, `ListBuckets`, multipart upload
  - **DynamoDB**: `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, `BatchWriteItem`, `BatchGetItem`, `TransactWriteItems`, `TransactGetItems`, `DescribeTable`
  - **SQS**: `SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `PurgeQueue`, `GetQueueUrl`, `ListQueues`
  - **SSM**: `PutParameter`, `GetParameter`, `GetParametersByPath`
  - **SecretsManager**: `CreateSecret`, `PutSecretValue`, `GetSecretValue`
  - **ElastiCache**: `CreateCacheCluster`, `DescribeCacheClusters`, `CreateReplicationGroup`, `DescribeReplicationGroups`
- SQS handles both query/form-encoded protocol (legacy botocore) and JSON protocol (`application/x-amz-json-1.0`, newer botocore)
- Chunked-transfer-encoding body decoder for S3 `PutObject` streaming uploads

#### Azure interceptor (`interceptors/azure/`)
- Transport-level patch of `azure.core.pipeline.transport.RequestsTransport.send`
- Direct patch of `BlobClient.download_blob` for streaming download support
- Direct patch of `ServiceBusClient.from_connection_string` for AMQP client mock
- Auth URL detection and mock token responses (IMDS, JWKS, OpenID config, token endpoint)
- Full storage-backed implementations for:
  - **Blob Storage**: `PUT` (upload), `GET` (download + list), `DELETE`
  - **Cosmos DB**: upsert, get, query (via `x-ms-documentdb-isquery` header), delete, list, account discovery
  - **Service Bus**: HTTP REST send/receive + full AMQP mock client (`_MockServiceBusClient`, sender, receiver, `complete_message`)
  - **Key Vault**: `PUT`/`PATCH` (set secret), `GET` (get secret, list secrets), `DELETE` (soft-delete shape)
- ARM/AKS/ACI/ContainerApps/SQL/Redis fall through to config-mock responses

#### Local persistence layer (`storage/`)
- **Blob** (`storage/blob.py`): filesystem-backed S3 + Azure Blob with per-object metadata JSON sidecars
- **NoSQL** (`storage/nosql.py`): JSON-file-backed key-value store for DynamoDB, SQS, Cosmos DB, Key Vault, Service Bus, SSM, SecretsManager
- **Cache** (`storage/cache.py`): JSON-file-backed ElastiCache cluster and replication group store
- **SQL** (`storage/sql.py`): SQLite-backed relational store
- `StorageManager` convenience methods: `s3_put/get/delete/list`, `dynamo_put/get/update/delete/scan`, `sqs_enqueue/dequeue`, `cosmos_upsert/get`, `secret_put/get`, `ssm_put/get/get_by_path`, `az_blob_put/get/delete`, `cache_cluster_put/get/list`, `cache_rg_put/get/list`
- Workspace auto-created at `.mockmesh/` (configurable via `storage_path=`)

#### Kafka interceptor (`interceptors/kafka.py`)
- Patches `confluent_kafka.Producer` and `confluent_kafka.Consumer`
- Patches `kafka.KafkaProducer` and `kafka.KafkaConsumer` (kafka-python)
- Per-topic produce/consume response rules

#### RabbitMQ interceptor (`interceptors/rabbitmq.py`)
- Patches `pika.BlockingConnection`
- Per-queue/exchange publish and consume response rules

#### Structured logging (`core/logger.py`)
- JSON rotating log file at `<workspace>/logs/mockmesh.log`
- Optional console output (`console_log=True`), human-readable (`json_console=False`)
- All log records tagged with `mm_` prefixed extra fields
- Default: silent to stdout (file only)

#### Configuration system (`config/`)
- `ConfigLoader`: loads unified `custom_overrides.json` covering HTTP, AWS, Kafka, RabbitMQ rules
- `ConfigResolver` + `ResolutionTier` enum: tiered rule matching for HTTP, AWS, Kafka, RabbitMQ
- `responses_path=` folder: single argument replaces four per-service file params

### Changed

#### Interceptor module reorganisation
- `aws.py`, `aws_s3.py`, `aws_dynamo.py`, `aws_sqs.py`, `aws_misc.py` moved into `interceptors/aws/` subpackage as `plugin.py`, `s3.py`, `dynamo.py`, `sqs.py`, `misc.py`
- `azure.py`, `azure_utils.py`, `azure_blob.py`, `azure_cosmos.py`, `azure_keyvault.py`, `azure_servicebus.py` moved into `interceptors/azure/` subpackage as `plugin.py`, `utils.py`, `blob.py`, `cosmos.py`, `keyvault.py`, `servicebus.py`
- `interceptors/aws/__init__.py` and `interceptors/azure/__init__.py` re-export the plugin classes, keeping all existing import paths unchanged

#### Bug fixes included in this release
- **pip install failure**: `pyproject.toml` build-backend changed to `setuptools.build_meta`
- **botocore `NoCredentialsError`**: rewrote `AwsInterceptor` to patch `botocore.endpoint.Endpoint.make_request` instead of the credential chain
- **Log file not created**: fixed handler guard using `type(h)` exact-type checks
- **Console logs leaking to stdout**: removed hardcoded `print(msg)`; `console_log=False` is the default
- **`JSONDecodeError` on 204 No Content**: added `safe_json()` helper in `sample_app.py`
- **`AwsChunkedWrapper TypeError` on S3 PutObject**: added `_read_body()` helper
- **Chunked-encoding stored verbatim in blob**: added `_decode_chunked()` to `aws/s3.py`
- **`KeyError: 'UploadId'` on CreateMultipartUpload**: rewrote `_mock` with 4-tier priority
- **SNS `CreateTopic` / SQS `CreateQueue` returning `None`**: fixed catch-all truthy check
- **Azure Blob `download_blob` crash**: patched `BlobClient.download_blob()` directly instead of relying on transport
- **Cosmos DB `query_items KeyError: 'Documents'`**: fixed endpoint discovery and dispatch order
- **Service Bus AMQP connection error**: patched `ServiceBusClient.from_connection_string`
- **Service Bus body empty on receive**: rewrote `_extract_sb_body` with correct priority order
- **`text(encoding=None)` TypeError**: `FakeAzureResponse.text()` now accepts `Optional[str]`
- **`DefaultAzureCredential` token requests intercepted with wrong body**: added `_is_auth_url()` detection
- **Key Vault response shapes**: added `PATCH` support, `recoveryLevel`, `nextLink: null`, `deletedDate`, 404 shape
- **HTTP custom JSON override ignored**: fixed singleton guard bypass via resolver hot-swap
- **AWS custom JSON override tier ordering**: user config resolver now fires before `aws.json` defaults
- **SQS JSON protocol**: both form-encoded and `application/x-amz-json-1.0` protocols now supported

### Package metadata
- Version: `1.0.0`
- `Development Status` classifier updated to `5 - Production/Stable`
- `Operating System :: OS Independent` added
- `Topic :: Software Development :: Testing :: Mocking` added
- `Typing :: Typed` added
- Optional dependency groups: `aws`, `azure`, `kafka`, `rabbitmq`, `all`, `dev`
- `botocore` added as explicit optional dependency alongside `boto3`
- Full Azure SDK extras listed individually in `azure` group
- `build` and `twine` added to `dev` group for publishing workflow
- `Changelog` URL added to `[project.urls]`

---

*For upgrade instructions and per-section sample app documentation see `README.md` and `CUSTOM_CONFIG.md`.*
