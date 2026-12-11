# Changelog

All notable changes to MockMesh are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

---

## [1.0.0] — 2026-12-11 (First Stable Release)

First stable release: the development status moves from Beta to Production/Stable. A rewrite focused on simplicity, correctness and observability. The Python API is unchanged and only extended. See *Changed* for the packaging change (SDKs are now optional extras) and for behaviour changes that make the mocks match the real services more closely.

### Architecture: one pipeline for every provider
- Every intercepted call -- HTTP, AWS, Azure, GCP, Kafka, RabbitMQ, SQL, MongoDB, Redis and third-party plugins -- is now a `mockmesh.Call` answered by one shared pipeline: custom handler → user rule → emulator → fallback policy. Provider code only adapts a client library to a `Call`, so every feature below works the same for all providers.
- **Universal HTTP layer**: `urllib3` (and therefore `requests`, the Azure SDK and google-auth), `httpx` (sync *and* async) and `http.client`/`urllib` are intercepted at the transport, each call exactly once. Azure and GCP plug into it as routes.
- **Azure** requests from the real SDK clients are answered by wire-accurate emulators instead of fake client classes; Service Bus and Event Hubs keep lightweight AMQP fakes that run through the same pipeline.
- **GCP gRPC**: `google-cloud-*` clients that use gRPC (Pub/Sub, Secret Manager …), sync and async (`grpc.aio`), are transcoded to their REST form and answered by the existing GCP emulators. Pub/Sub's streaming pull (`subscriber.subscribe()`) is emulated. Without Application Default Credentials, Google clients get anonymous credentials.
- MongoDB and Redis gained custom handlers and rules; Kafka rules can match `operation` and `group`; SQL, Service Bus and Event Hubs accept rules.

### Added
- **Call journal**: `engine.calls` / `mockmesh.calls()` records every call (`provider`, `operation`, `target`, `source`, `status`, `duration_ms` …) with `filter()`, `count()` and `last`; `journal_size=` bounds it. Idle polls (no message) are not recorded.
- **OpenTelemetry**: each call becomes a span following the semantic conventions (`http.*`, `rpc.*`, `db.*`, `messaging.*`) when `opentelemetry-api` is installed (`pip install "mockmesh[otel]"`). `telemetry=` takes `False` or a `TracerProvider`; `capture_payloads=True` adds bodies.
- **Rule validation**: rules files are checked on start-up and every problem is reported at once as `mockmesh.ConfigError` with "did you mean" hints. `mockmesh validate <file>` / `python -m mockmesh validate` / `mockmesh.validate_config()`.
- Rule `match` fields for every provider (see README); plugins declare theirs with `rule_fields` and receive the user's rules from the engine.
- `mockmesh.ServiceError` -- raise from any handler to answer with an error; `register_service()` to add AWS or Azure service emulators.
- `py.typed` marker; `Call`, `Reply`, `CallJournal`, `CallRecord`, `ConfigError` exported.
- Real Azure SDK coverage: blob containers (create/delete/list), block lists, copy, metadata and content type, ranged reads, prefix/delimiter listing; queue visibility timeouts, dequeue counts, pop receipts, peek/update/clear; OData `$filter`/`$select` for tables; App Configuration labels, key/label filters and read-only locks.
- CI workflow: ruff, pytest on Python 3.9--3.13, and a job with no optional dependencies.
- `mockmesh.reset()` / `engine.reset()` — clear all mocked state without restarting.
- `persist=False` — throw-away workspace deleted on shutdown; `providers=[...]` — mock only selected providers.
- pytest plugin: `mockmesh` fixture (fresh, isolated engine per test) configurable with `@pytest.mark.mockmesh(...)`.
- `register_handler` works as a decorator, accepts glob patterns and aliases (`"s3.GetObject"`, `"GetObject"`, `"s3.*"`), passes only the arguments a handler names, and falls through to built-in behaviour when the handler returns `None`. New `unregister_handler`.
- AWS handlers may return a plain dict, or raise `mockmesh.AwsServiceError` to produce a modeled error (`s3.exceptions.NoSuchKey` …).
- Custom handlers for SQL (`"SELECT version()"`), Kafka (`"consume:<topic>"`) and RabbitMQ (`"consume:<queue>"`).
- S3: multipart uploads, ranged `GetObject`, `Delimiter`/`CommonPrefixes`, pagination, `CopyObject` metadata, real MD5 ETags.
- DynamoDB: key schemas from `CreateTable`, composite keys, `Query`/`Scan` with key-condition, filter and projection expressions, `UpdateExpression` (`SET`/`REMOVE`/`ADD`/`DELETE`), condition expressions, batch and transactional operations, pagination.
- SQS: queue registry, attributes, message attributes, visibility changes, batch operations.
- Kafka and RabbitMQ round-trips: produced/published messages are consumed back (per Kafka `group.id`; RabbitMQ exchanges, bindings, ack/nack/requeue).
- Redis: expiring keys (`ex`/`px`/`expire`/`ttl`/`pttl`), `decode_responses=True`, `redis.from_url`; `storage.redis_set` accepts plain values.
- SQL runs on SQLite: joins, aggregates, expressions, `RETURNING`, constraints (driver-native `IntegrityError`), Postgres/MySQL DDL and parameter-style translation.
- `streaming.json` in the responses folder; `gcp` and `azure` URL rules from user config are honoured.
- SQL transactions: with `autocommit` off the first write opens a transaction that `commit()` keeps and `rollback()` undoes; `BEGIN` / `COMMIT` / `ROLLBACK` / `SAVEPOINT` statements, `with conn:` (rollback on error), pymysql's `autocommit(True)` / `get_autocommit()`, mysql-connector's `start_transaction()`, and asyncpg's `async with conn.transaction()`. MySQL DDL commits implicitly. Lenient differences from a real server are documented (other connections see uncommitted rows; `close()` keeps uncommitted writes).
- Cloud Storage via `google-cloud-storage`: multipart and resumable (chunked) uploads, checksums (`crc32c`, `md5Hash`, `X-Goog-Hash`) that the client verifies, ranged downloads, custom metadata and content types, `prefix` / `delimiter` listing, `copy_blob`, `rewrite` and `compose`.
- Secret Manager version states: `disable`, `enable` and `destroy` change the version, and accessing a disabled or destroyed version raises `FailedPrecondition`; `update_secret` (labels, annotations …) and `list_secret_versions` work.
- Service Bus: topics and subscriptions (each subscription gets every message, including ones sent before it was first used), `abandon` / `dead_letter` / `defer` / `renew_message_lock`, `receive_deferred_messages`, the dead-letter sub-queue, `peek_messages`, receiver iteration, receive-and-delete mode, `schedule_messages` / `cancel_scheduled_messages`, `create_message_batch`, session filtering, lock expiry and max-delivery-count dead-lettering. Received messages carry the SDK's properties (`message_id`, `sequence_number`, `delivery_count`, `application_properties`, `subject` …) and `str(msg)` returns the body.
- `ServiceBusClient(namespace, credential)` and the Event Hubs client constructors are intercepted, not only `from_connection_string`.

- **Async clients**: `aiohttp`, the `azure.*.aio` SDKs (Blob, Key Vault, Cosmos, Queue, Table, App Configuration, Service Bus, Event Hubs), `redis.asyncio`, `psycopg.AsyncConnection`, `aiomysql` and `asyncpg` pools, `pymongo.AsyncMongoClient` and `motor`.
- **Strict mode**: `strict=True` (or a list of providers) -- unknown operations raise `UnknownOperationError`, emulator failures raise `InterceptError`, and missing S3/GCS objects, secrets, parameters, queues, topics and blobs get the real service's error.
- **Record and replay**: `record="file.json"` sends unanswered HTTP / Azure / GCP REST / AWS calls to the real service and saves the responses as rules that later runs replay. Credentials and secrets are never saved; binary bodies use the new `body_base64` response key; AWS rules can match `target`.
- **Fault injection**: `mockmesh.inject_fault()` / `clear_faults()` and a `"fault"` key in rules -- latency (`delay_ms`), error responses converted to each client's native error, or exceptions, with `rate` / `seed`, `times` and `after`.
- **Journal assertions**: `calls.assert_called(times=…, **criteria)` and `assert_not_called()`; `filter()` matches dict criteria (e.g. `params`) as subsets.
- **Event Hubs** consumer callback API: `receive` / `receive_batch` with `on_event`, `starting_position`, partitions, per-consumer-group checkpoints, `on_error`; producer `send_event`, partition keys and properties.
- **Service Bus**: `ServiceBusAdministrationClient` (sync and aio) for queues, topics, subscriptions, rules and runtime message counts; topic subscriptions honour `SqlRuleFilter` and `CorrelationRuleFilter`.
- **SNS, EventBridge and Kinesis** emulators: SNS fan-out to SQS with filter policies and raw delivery; EventBridge rules routing `PutEvents` to SQS, SNS and Kinesis; Kinesis streams, shards and shard iterators.
- **MongoDB** emulator rebuilt on MongoDB semantics: dotted paths and arrays in queries, all common query and update operators, upserts, projections, multi-key sorts, `find_one_and_*`, `bulk_write`, `distinct`, unique indexes (`DuplicateKeyError`), aggregation stages and expressions; new ids are `ObjectId`s and BSON types survive restarts.
- SQL dict rows (`DictCursor`, `RealDictCursor`, `dict_row`, `dictionary=True`), per-driver `execute()` return values, `conn.transaction()` for psycopg 3.
- Nightly *SDK drift* workflow: the test suite against the newest release of every client library.

### Changed
- **Breaking (packaging):** MockMesh has no required dependencies. It mocks the SDKs your project already has; `pip install "mockmesh[all]"` installs every SDK as 0.1.0 did, and per-provider extras remain (`aws`, `azure`, `kafka` …, plus new `httpx` and `otel`).
- HTTP and GCP are always available (they no longer depend on `requests`).
- The default log level is `INFO`: one log line per intercepted call.
- `http` URL rules also apply to Azure and GCP hosts.
- Azure clients behave like the real SDK: listings return `ItemPaged` (wrap in `list()`), `create_entity` returns metadata (use `get_entity` for the entity), and `query_entities` needs a filter.
- Workspace storage is safe across processes (file locks, atomic writes) and much faster: cached reads, no deep copies, single-pass JSON encoding (DynamoDB `PutItem` on a 2,000-item table: 13.8 → 3.0 ms).
- Driver errors from the SQL emulator (`IntegrityError`, `ProgrammingError`) always reach your code, regardless of the fallback mode.
- S3 `GetObject` returns `Body` as a `botocore` `StreamingBody` (call `.read()`), and timestamps as `datetime`, like real boto3.
- DynamoDB enforces `ConditionExpression` (raises `ConditionalCheckFailedException`).
- `urllib` requests answered with a 4xx/5xx status raise `urllib.error.HTTPError`, like the real library.
- Unsupported SQL logs a warning and returns an empty result (raises with `fallback_mode="error"`).
- Each engine owns its plugins; patches are always restored exactly on `shutdown()`.
- A missing optional SDK only disables its provider instead of failing startup.
- `initialize()` warns when called again with different arguments.

### Fixed
- Concurrent processes sharing a workspace lost writes (127 of 400 kept in a 4-process test) and could crash with `database is locked`.
- Azure: `query_entities` ignored its filter; read-only App Configuration settings could be deleted; App Configuration keys were stored URL-encoded and filters were ignored; Storage Queue replied with JSON instead of XML.
- GCP: Secret Manager ignored the project on create, always returned the latest version and a fake `dataCrc32c`; `POST /storage/v1/b` ignored the bucket name; google-auth spent ~3 s per client probing the GCE metadata server.
- Kafka rules could not match on `operation`/`group`; rule-driven Kafka/RabbitMQ messages were reported as emulator answers.
- Pub/Sub: subscriptions of the same topic competed for messages instead of each receiving all of them; `nack` never redelivered; `publishTime` was a constant.
- Kafka/RabbitMQ rules from `config_path` were ignored.
- `azure.json` defaults were invalid JSON; user `gcp`/`azure` rules were never consulted.
- Azure Key Vault `set_secret` stored a placeholder instead of the real value.
- RDS and ElastiCache handlers ignored request parameters.
- DynamoDB composite keys collided and attribute types were lost.
- Redis stored `bytes` values as their `repr`; TTLs were never enforced.
- S3 keys containing `..` could escape the workspace directory.
- The log file did not follow a changed workspace; stale plugins leaked between engines.
- `MANIFEST.in` referenced a missing file.
- Azure `DefaultAzureCredential` and `ClientSecretCredential` failed against the mock: managed-identity tokens lacked `resource`, the OpenID configuration lacked `authorization_endpoint` (and was not tenant-specific), MSAL instance discovery got the IMDS document, and the Key Vault challenge named a fixed tenant that other tenants' credentials refused.
- Secret Manager `disable_secret_version` / `destroy_secret_version` were routed to *create* and wiped the secret's versions; `list_secret_versions` returned nothing and `update_secret` added an empty version.
- `google-cloud-storage` uploads were answered but not stored, and downloading a missing object returned the default metadata JSON as the file's content (it is now empty, like S3).
- A `ServiceError` (e.g. `AwsServiceError(..., status=404)`) raised by a handler or emulator was journaled without its status.
- gRPC calls answered with an HTTP 400 `FAILED_PRECONDITION` error surfaced as `INVALID_ARGUMENT`; the body's `error.status` now decides the gRPC code.

---

## [0.0.1] — 2026-03-22 (First Beta Release)

### Added

#### Core engine & plugin system
- `mockmesh.initialize()` — single call activates all interceptors; no return value capture required
- `mockmesh.engine()` — context-manager variant for scoped test or CI runs
- `mockmesh.shutdown()` — clean teardown with storage flush
- Singleton guard in `initialize()`: safe to call multiple times in same process
- `BasePlugin` ABC with `activate()` / `deactivate()` lifecycle hooks
- `PluginRegistry` — auto-discovers and loads all built-in interceptors
- `detect_available_providers()` — inspects installed packages at startup; only registers interceptors whose dependencies are present — no `providers=` argument needed
- `active_providers` property on `MockMeshEngine` reflects what was auto-detected

#### Standardized `_config` sections in all default JSON files
- Every built-in default JSON file (`aws.json`, `azure.json`, `gcp.json`, `sql.json`, `http.json`, `streaming.json`, `nosql.json`) now includes a `_config` section alongside `_meta`
- **`{_config.xxx}` placeholder syntax** — provider-specific values (account IDs, regions, project IDs) are defined once in `_config` and referenced via placeholders throughout response bodies
- `_resolve_config_placeholders()` — recursive resolver in `interceptors/loader.py` that walks dicts/lists/strings and replaces `{_config.xxx}` with top-level string values from `_config` at load time
- `_config` is preserved during JSON loading (not stripped like `_meta` and other `_`-prefixed keys)
- AWS `_config`: `account_id`, `region`, `mock_uuid`, `rds` (moved from top-level `rds_config`)
- Azure `_config`: `region`, `subscription_id`, `resource_group`, `vault_host`, `auth` (moved from top-level)
- GCP `_config`: `project_id`, `project_id_auth`, `project_number`, `auth` (moved from top-level)
- SQL `_config`: `connection` (moved from top-level)
- NoSQL `_config`: `default_database`
- Placeholder resolution does not affect RDS runtime templates (`{region}`, `{account}`, `{identifier}`) — these use a different pattern that does not match `{_config.xxx}`

#### Graceful failure handling and fallback system
- `FallbackConfig` dataclass (`core/fallback.py`) with three modes:
  - `"mock"` (default) — return a generic mock response on interceptor error
  - `"passthrough"` — call the real (unpatched) service on error
  - `"error"` — raise `InterceptError` with full context
- Per-provider fallback overrides via `fallback_config.provider_overrides`
- `on_intercept_error` callback: `(provider, operation, exception) -> optional_response`
- `safe_intercept()` wrapper — every interceptor's hot path now runs through this centralized error handler

#### Custom handler registration
- `mockmesh.register_handler(provider, operation, handler_fn)` — register a custom handler for any provider + operation pair
- `mockmesh.register_fallback(provider, fallback_fn)` — register a per-provider fallback function
- Both available as convenience functions on the module and as methods on `MockMeshEngine`

#### Error type hierarchy (`core/errors.py`)
- `MockMeshError` — base exception for all MockMesh errors
- `InterceptError(provider, operation, cause)` — raised when an interceptor fails
- `UnknownOperationError(provider, operation)` — raised for unrecognized operations

#### HTTP interceptor (`interceptors/http.py`)
- Patches `requests.adapters.HTTPAdapter.send` and `urllib.request.OpenerDirector.open` at transport level
- URL matching: exact, glob (`*`), `url_contains` substring; method filtering per rule
- Custom status codes and response headers per rule; rules evaluated top-to-bottom

#### AWS interceptor (`interceptors/aws/`)
- Transport-level patch of `botocore.endpoint.Endpoint.make_request` — no credentials needed
- 18 services, 290+ operations covered via built-in `aws.json` defaults
- Full storage-backed implementations for S3, DynamoDB, SQS, SSM, SecretsManager, ElastiCache
- **RDS / Aurora** (`interceptors/aws/rds.py`) — 47 operations across all major engines:
  - Engines: MySQL, PostgreSQL, MariaDB, Oracle EE/SE2, SQL Server (all editions), Aurora MySQL, Aurora PostgreSQL, Aurora Serverless v2
  - Resources: DB instances, Aurora clusters, snapshots, parameter groups, cluster parameter groups, subnet groups, option groups, RDS Proxy, event subscriptions

#### Azure interceptor (`interceptors/azure/`)
- `cloud_provider_for_url()` gate in `_mock_send` skips non-Azure URLs
- `MockAzureCredential` in `interceptors/azure/utils.py` — satisfies azure-mgmt-* auth pipeline without real credentials
- Full storage-backed: Blob, Cosmos DB, Service Bus, Key Vault
- ARM config-mock: SQL, Redis, AKS, ACI, ContainerApps
- Azure Event Hubs interceptor — mock `EventHubProducerClient` and `EventHubConsumerClient`
- Azure Storage Queue interceptor — mock `QueueClient` with send/receive/delete/peek/clear
- Azure Table Storage interceptor — mock `TableClient` and `TableServiceClient`
- Azure App Configuration interceptor — mock `AzureAppConfigurationClient`

#### GCP interceptor (`interceptors/gcp/`)
- URL dispatch architecture via `HttpInterceptor.register_url_dispatcher()` — avoids fragile ordering dependencies
- `cloud_provider_for_url()` replaces local `_GCP_URL_MARKERS`
- GCS, Pub/Sub, Secret Manager, Firestore — all storage-backed
- BigQuery, Spanner, GKE, Cloud Run — config-mock defaults

#### Direct SQL interceptor (`interceptors/sql.py`)
- Patches `connect()` on **psycopg2**, **psycopg3**, **pymysql**, **mysql-connector-python**, **aiomysql**, and **asyncpg**
- `MockConnection` / `MockCursor` implementing full DB-API 2.0 interface
- SQL parsing: `CREATE TABLE`, `DROP TABLE [IF EXISTS]`, `INSERT`, `UPDATE`, `DELETE`, `SELECT` with `WHERE`, `ORDER BY`, `LIMIT`, `COUNT(*)`
- Placeholder support: `%s`, `?`, `$N`

#### MongoDB interceptor (`interceptors/mongodb.py`)
- Patches `pymongo.MongoClient` with in-memory mock
- Full CRUD: `insert_one`, `insert_many`, `find`, `find_one`, `update_one`, `delete_one`, `delete_many`
- Query operators: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$regex`, `$and`, `$or`
- Cursors with `sort`, `limit`, `skip`; aggregation with `$match` and `$project`

#### Redis interceptor (`interceptors/redis_cache.py`)
- Patches `redis.Redis` and `redis.StrictRedis` with in-memory mock
- Strings, hashes, lists, sets, key operations, pipelines, multiple databases

#### Kafka interceptor (`interceptors/kafka.py`)
- Replaces `confluent_kafka.Producer/Consumer` and `kafka.KafkaProducer/KafkaConsumer`
- Topic-based rule matching

#### RabbitMQ interceptor (`interceptors/rabbitmq.py`)
- Replaces `pika.BlockingConnection` with mock
- Queue/exchange-based rule matching

#### Local persistence layer (`storage/`)
- **Blob** (`storage/blob.py`): filesystem-backed S3 + Azure Blob + GCS with per-object metadata sidecars
- **NoSQL** (`storage/nosql.py`): JSON-file-backed key-value store
- **Cache** (`storage/cache.py`): ElastiCache cluster and replication group store
- **SQL** (`storage/sql.py`): SQLite-backed relational store
- **Storage segregation by provider**: Runtime storage directories organized by provider/category (`blob/aws/`, `nosql/azure/`, `nosql/mongodb/`, `cache/aws/`, `sql/standalone/`, etc.)
- `StorageManager` helpers for MongoDB (`mongo_insert`, `mongo_find`, etc.) and Redis (`redis_set`, `redis_get`, etc.)

#### Structured logging (`core/logger.py`)
- JSON rotating log file at `<workspace>/logs/mockmesh.log`
- Optional console output (`console_log=True`), human-readable (`json_console=False`)

#### Configuration system (`config/`)
- `ConfigLoader`: loads unified JSON configuration covering HTTP, AWS, Kafka, RabbitMQ rules
- `ConfigResolver` + `ResolutionTier` enum: single-pass tiered rule matching
- 4-tier resolution: user overrides → folder overrides → storage → built-in defaults

#### Shared SQL helpers (`interceptors/common_sql.py`)
- `ENGINE_PORTS`, `DEFAULT_ENGINE_VERSIONS` — single source of truth for both RDS and direct SQL
- `MockSQLExecutor` — routes SQL to per-verb handlers backed by the NoSQL store
- ARN and endpoint builder helpers shared with `aws/rds.py`

### Package
- `requests`, `boto3`, `botocore`, all `azure-*`, `confluent-kafka`, `kafka-python`, `pika`, `psycopg2-binary`, `pymysql`, `mysql-connector-python`, `pymongo`, `redis` in `dependencies`
- Optional extras: `http`, `aws`, `azure`, `gcp`, `kafka`, `rabbitmq`, `sql`, `mongodb`, `redis`, `dev`

---