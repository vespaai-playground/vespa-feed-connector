# Vespa Feed Connector — Spark Client Example

## Table of contents

- [Spark client example module](#spark-client-example-module)
- [TL;DR](#tldr)
- [What this module provides](#what-this-module-provides)
- [What you typically implement per client](#what-you-typically-implement-per-client)
- [Spark helper (recommended)](#spark-helper-recommended)
- [Spark helper from Properties](#spark-helper-from-properties)
- [conditionNotMet behavior](#conditionnotmet-behavior)
- [Vespa operation parameters](#vespa-operation-parameters)
- [Event sinks](#event-sinks)
- [Batching](#batching)
- [Local testing](#local-testing)
- [E2E test (local sink)](#e2e-test-local-sink)
- [E2E test (real Vespa)](#e2e-test-real-vespa)
- [Vespa Cloud testing](#vespa-cloud-testing)
- [Local Vespa (Docker) setup](#local-vespa-docker-setup)
- [Creating another client module](#creating-another-client-module)

## Spark client example module

This module shows one way to assemble a Spark feeder with opinionated config keys,
Row mappers, and a default Vespa client sink. It is intended as a Spark-specific
reference that other connector examples can copy or adapt (not a supported API).

If you are building another Spark-based client, copy this module and customize
config/mappers. If new connector modules are added (Kafka/Logstash/etc.), they
should ship a matching `<connector>-client-example` module for their integration layer.

## TL;DR

1. Build config (`SparkFeedConnectorConfig` or `Properties`).
2. Pick a row mapper (`RowFeedOperationMapper` or your own).
3. Call `SparkFeedConnector.feed(...)` / `feedStreaming(...)`.
4. For E2E: run `mvn -pl spark-client-example -am -Pe2e verify` (local sink) or
   `mvn -pl spark-client-example -am -Pe2e-vespa verify` (real Vespa).
5. For a non-Spark minimal E2E, see [Minimal E2E (no Spark)](#minimal-e2e-no-spark).

What you must provide:
- A `FeedOperationMapper<Row>` to translate input rows into `FeedOperation`s.
- A DLQ choice (`NoopDeadLetterQueue` for dev or a real `DeadLetterQueue` for prod).
- Metrics/event sinks appropriate for your environment (for local dev: `StdoutMetrics` +
  `SystemErrFeedEventSink`; for production: `Slf4jMetrics` + `Slf4jFeedEventSink`).

## What this module provides

- `SparkFeedConnectorConfig` and `SparkFeedConnectorConfigKeys` for property-driven config.
- `SparkFeedConnectorAssembler` to build a `FeederFactory` from config.
- `SparkMapperAssembler` to choose a row mapper based on properties.
- Row mappers: `RowFeedOperationMapper`, `RowIdPrefixFeedOperationMapper`,
  `RowVespaIdFeedOperationMapper` (all `Serializable` for Spark).

## What you typically implement per client

- Custom row mappers if the input schema or ID strategy differs.
- Config keys and assembly logic (or a builder) to match client defaults.
- DLQ, Metrics, RetryPolicy, and FailureClassifier wiring for production.
- Optional custom `OperationSinkFactory` if you need non-default client behavior.
- Optional custom `FeedEventSink` if you want structured logging.

## Minimal input/output example (copy-paste friendly)

The simplest workable flow is:
1) a DataFrame with two columns: `id` and `json`
2) `RowFeedOperationMapper("id", "json")`
3) `SparkFeedConnector.feed(...)`

Example input row:

```text
id = "doc-1"
json = {"title":"Hello","year":2024}
```

Mapper behavior (using `RowVespaIdFeedOperationMapper`):
- Document id produced: `id:example:example_doc::doc-1`
- Operation: `PUT`
- Document body: the `json` string as-is

Minimal wiring (no custom classes needed):

```java
SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
  .build();

FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
  "example",
  "example_doc",
  "id",
  "json"
);
SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
```

## Minimal E2E (no Spark)

If you want the smallest possible end-to-end usage outside Spark, you can use
the core feeder directly:

```java
Feeder feeder = new QueueingFeeder(
  new ArrayBlockingQueue<>(10_000),
  new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  new DefaultRetryPolicy(3, 200, 5_000),
  new NoopDeadLetterQueue(),
  new NoopMetrics(),
  new SystemClock()
);

feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::1", "{\"a\":1}"));
feeder.enqueue(new FeedOperation(FeedOperation.Type.UPDATE, "id:ns:doc::1", "{\"fields\":{\"b\":2}}"));
feeder.enqueue(new FeedOperation(FeedOperation.Type.REMOVE, "id:ns:doc::2", null));

feeder.close(); // blocks until drained (or throws on fatal failure)
```

Minimal dataset creation example:

```java
SparkSession spark = SparkSession.builder().appName("vespa-feed").master("local[*]").getOrCreate();

List<Row> rows = Arrays.asList(
  RowFactory.create("doc-1", "{\"title\":\"Hello\",\"year\":2024}"),
  RowFactory.create("doc-2", "{\"title\":\"World\",\"year\":2025}")
);

StructType schema = new StructType()
  .add("id", DataTypes.StringType, false)
  .add("json", DataTypes.StringType, false);

Dataset<Row> dataset = spark.createDataFrame(rows, schema);
```

If your input has a different schema, implement a custom `FeedOperationMapper<Row>`
in your own module and plug it in the same way.

Minimal streaming example (file source):

```java
SparkSession spark = SparkSession.builder().appName("vespa-feed-streaming").master("local[*]").getOrCreate();

StructType schema = new StructType()
  .add("id", DataTypes.StringType, false)
  .add("json", DataTypes.StringType, false);

Dataset<Row> streamingDataset = spark.readStream()
  .schema(schema)
  .json("/tmp/vespa-input");

SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
  .build();

FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
  "example",
  "example_doc",
  "id",
  "json"
);

SparkFeedConnector.feedStreaming(streamingDataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
```

Structured streaming checkpoint note:
- Always set a checkpoint location on your streaming query so Spark can track offsets and recover.
- Use a durable path (HDFS/S3/GCS) in production; local disk is fine for dev.
- If you change schema or mapper semantics, consider a new checkpoint location to avoid reprocessing.

Checkpointed streaming example (foreachBatch):

```java
streamingDataset.writeStream()
  .foreachBatch((org.apache.spark.api.java.function.VoidFunction2<Dataset<Row>, Long>)
    (batch, batchId) -> SparkFeedConnector.feed(batch, SparkFeedConnectorAssembler.buildFactory(config), mapper))
  .option("checkpointLocation", "/tmp/vespa-checkpoints")
  .start()
  .processAllAvailable();
```

CSV source example:

```java
Dataset<Row> dataset = spark.read()
  .option("header", "true")
  .schema(schema)
  .csv("/tmp/vespa-input.csv");
```

Kafka source example (structured streaming):

```java
Dataset<Row> kafka = spark.readStream()
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "vespa-input")
  .option("startingOffsets", "latest")
  .load();

Dataset<Row> streamingDataset = kafka.selectExpr(
  "CAST(key AS STRING) AS id",
  "CAST(value AS STRING) AS json"
);
```

Kafka package note:
- For Spark, include the Kafka source artifact matching your Spark/Scala versions, e.g.
  `org.apache.spark:spark-sql-kafka-0-10_2.12:<spark_version>`.
- For `spark-submit`, you can also pass `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:<spark_version>`.

Scenario reference:
- See `spark-client-example/src/test/java/ai/vespa/example/feed/impl/spark/ScenarioExamplesTest.java` for
  copy-pasteable minimal examples (disabled by default).
- To run locally, remove the class-level `@Disabled` annotation or copy a method into your own test.

### Alternative: prefix-based IDs (zero custom code)

If you already store document IDs externally (or want a quick namespace prefix),
use `RowIdPrefixFeedOperationMapper`:

```text
id = "a-123"
json = {"title":"Hello","year":2024}
prefix = "id:music:album::"
```

Produces document id: `id:music:album::a-123`

```java
FeedOperationMapper<Row> mapper = new RowIdPrefixFeedOperationMapper(
  "id",
  "json",
  "id:music:album::"
);
SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
```

### Custom mapper stub (for client modules)

Create a small class in your module and wire it in:

```java
public final class MyRowMapper implements FeedOperationMapper<Row>, Serializable {
  @Override
  public FeedOperation map(Row row) {
    String id = row.getAs("id");
    String json = row.getAs("json_payload");
    return new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::" + id, json);
  }
}
```

Then:

```java
FeedOperationMapper<Row> mapper = new MyRowMapper();
SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
```

## Spark helper (recommended)

Spark requirement:
- The `FeederFactory` and `FeedOperationMapper<Row>` used inside Spark closures
  must be `Serializable` or constructed inside the task.
- `SparkFeedConnectorAssembler.buildFactory(...)` returns a config-backed, serializable
  factory that re-creates the internal feeder on each executor.

```java
SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
  .token("vespa-access-token") // or .mtls("/path/cert.pem", "/path/key.pem")
  .dlqPath("build/dlq.txt")    // optional, local file per executor
  .dlqBuffering(100, 2000)     // optional: flush every N writes or by interval (ms)
  .retryPolicy(6, 200, 30_000) // optional
  .completionRetryPolicy(0, 200, 30_000) // optional (0 disables after-accept retries)
  .circuitBreaker(5, 5_000)    // optional (0,0 disables)
  .maxInFlight(256)            // optional (default)
  .closeTimeoutMs(30_000)      // optional (default)
  .completionFailurePolicy("FAIL_FAST") // after-accept failure policy; or "DLQ_AND_CONTINUE"
  .dlqFailurePolicy("IGNORE")      // or "FAIL_FAST"
  .conditionNotMetPolicy("FAIL")   // or "IGNORE"/"RETRY"
  .eventSink("stderr")             // or "noop"/"jul"/"slf4j"
  .errorReporter("stderr")         // or "noop"/"slf4j"
  .metrics("noop")                 // or "stdout"/"slf4j"
  .operationTimeoutMs(5000L)       // optional: Vespa operation timeout
  .operationRoute("default")       // optional: Vespa route
  .operationTraceLevel(2)          // optional: Vespa tracelevel
  .batchSize(50)                   // optional: batch size for batch-capable sinks
  .batchMaxWaitMs(25)              // optional: max wait to fill batch
  .queueCapacity(50_000)       // optional
  .build();

FeedOperationMapper<Row> mapper = new RowFeedOperationMapper("id", "json");

SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
// or streaming:
// SparkFeedConnector.feedStreaming(streamingDataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
```

For a minimal Spark setup, use the `SparkFeedConnectorConfig` builder above and only set
endpoint/auth plus the defaults you care about (queue capacity, max inflight, retries).

## Spark helper from Properties

If you prefer properties-based wiring:

```java
Properties props = new Properties();
props.setProperty(SparkFeedConnectorConfigKeys.ENDPOINT, "http://localhost:8080");
props.setProperty(SparkFeedConnectorConfigKeys.AUTH_TOKEN, "vespa-access-token");
props.setProperty(SparkFeedConnectorConfigKeys.DLQ_QUEUE_PATH, "build/dlq.txt");
props.setProperty(SparkFeedConnectorConfigKeys.DLQ_FLUSH_EVERY_N, "100");
props.setProperty(SparkFeedConnectorConfigKeys.DLQ_FLUSH_INTERVAL_MS, "2000");
props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_ID_COLUMN, "id");
props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_JSON_COLUMN, "json");
props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_DEFAULT_TYPE, "PUT");
props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_NAMESPACE, "music");
props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_DOCUMENT_TYPE, "album");
props.setProperty(SparkFeedConnectorConfigKeys.COMPLETION_RETRY_MAX_RETRIES, "0");
props.setProperty(SparkFeedConnectorConfigKeys.COMPLETION_RETRY_BASE_BACKOFF_MS, "200");
props.setProperty(SparkFeedConnectorConfigKeys.COMPLETION_RETRY_MAX_BACKOFF_MS, "30000");
props.setProperty(SparkFeedConnectorConfigKeys.CIRCUIT_FAILURE_THRESHOLD, "5");
props.setProperty(SparkFeedConnectorConfigKeys.CIRCUIT_OPEN_DURATION_MS, "5000");
props.setProperty(SparkFeedConnectorConfigKeys.MAX_IN_FLIGHT, "256");
props.setProperty(SparkFeedConnectorConfigKeys.CLOSE_TIMEOUT_MS, "30000");
props.setProperty(SparkFeedConnectorConfigKeys.COMPLETION_FAILURE_POLICY, "FAIL_FAST");
props.setProperty(SparkFeedConnectorConfigKeys.DLQ_FAILURE_POLICY, "IGNORE");
props.setProperty(SparkFeedConnectorConfigKeys.RESULT_CONDITION_NOT_MET_POLICY, "FAIL");
props.setProperty(SparkFeedConnectorConfigKeys.EVENT_SINK, "stderr");
props.setProperty(SparkFeedConnectorConfigKeys.ERROR_REPORTER, "stderr");
props.setProperty(SparkFeedConnectorConfigKeys.METRICS, "noop");
props.setProperty(SparkFeedConnectorConfigKeys.OPERATION_TIMEOUT_MS, "5000");
props.setProperty(SparkFeedConnectorConfigKeys.OPERATION_ROUTE, "default");
props.setProperty(SparkFeedConnectorConfigKeys.OPERATION_TRACELEVEL, "2");
props.setProperty(SparkFeedConnectorConfigKeys.BATCH_SIZE, "50");
props.setProperty(SparkFeedConnectorConfigKeys.BATCH_MAX_WAIT_MS, "25");

SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(props),
  SparkMapperAssembler.buildRowMapper(props));
```

Properties keys are defined in `SparkFeedConnectorConfigKeys`:

```text
vespa.endpoint
vespa.auth.token
vespa.auth.certPath
vespa.auth.keyPath
vespa.queue.capacity
vespa.retry.maxRetries
vespa.retry.baseBackoffMs
vespa.retry.maxBackoffMs
vespa.completion.retry.maxRetries
vespa.completion.retry.baseBackoffMs
vespa.completion.retry.maxBackoffMs
vespa.circuit.failure.threshold
vespa.circuit.open.ms
vespa.dlq.queue.path
vespa.dlq.flush.every
vespa.dlq.flush.interval.ms
vespa.inflight.max
vespa.close.timeout.ms
vespa.completion.failure.policy
vespa.dlq.failure.policy
vespa.result.conditionNotMet
vespa.event.sink
vespa.error.reporter
vespa.metrics
vespa.operation.timeout.ms
vespa.operation.route
vespa.operation.tracelevel
vespa.batch.size
vespa.batch.maxWaitMs
vespa.mapper.id.column
vespa.mapper.id.prefix
vespa.mapper.namespace
vespa.mapper.documentType
vespa.mapper.json.column
vespa.mapper.type.column
vespa.mapper.default.type
```

If `vespa.mapper.id.prefix` is set, the mapper builds document IDs as `prefix + idColumn`.
If `vespa.mapper.namespace` and `vespa.mapper.documentType` are set, the mapper builds IDs as
`id:{namespace}:{documentType}::{idColumn}`.

### Retry configuration

Retries are split into submit-time retries and optional after-accept retries:

- Submit-time retries: `vespa.retry.*`
- After-accept retries: `vespa.completion.retry.*` (set `maxRetries=0` to disable)
- Circuit breaker: `vespa.circuit.*` (set both to 0 to disable)

Example:

```text
vespa.retry.maxRetries=6
vespa.retry.baseBackoffMs=200
vespa.retry.maxBackoffMs=30000
vespa.completion.retry.maxRetries=0
vespa.completion.retry.baseBackoffMs=200
vespa.completion.retry.maxBackoffMs=30000
```

### conditionNotMet behavior

`vespa.result.conditionNotMet` controls how conditional writes are handled:

- `FAIL` (default): fail the feeder.
- `IGNORE`: treat as success.
- `RETRY`: retry (use with low retry counts).
- `LOG_ONLY`: log the condition and continue.
- `DLQ_AND_CONTINUE`: write to DLQ and continue.

Recommended defaults:
- Batch backfills: `IGNORE`
- Strict pipelines: `FAIL`
- Streaming/out-of-order updates: `RETRY` (low retry counts)

## Vespa operation parameters

You can optionally set `vespa.operation.timeout.ms`, `vespa.operation.route`,
and `vespa.operation.tracelevel` to control feed request behavior.
If unset, the Vespa feed client defaults are used.

## Event sinks

`vespa.event.sink` supports:
- `stderr` (default)
- `noop`
- `jul` (java.util.logging)
- `slf4j` (requires an slf4j binding on the classpath)

## Error reporters

`vespa.error.reporter` controls internal/infra error reporting (DLQ write/close,
event sink emit failures). Supported values:
- `stderr` (default)
- `noop`
- `slf4j` (requires an slf4j binding on the classpath)

## Metrics

`vespa.metrics` controls metrics emission. Supported values:
- `noop` (default)
- `stdout` (local dev, dependency-free)
- `slf4j` (requires an slf4j binding on the classpath)

## S3 DLQ example (stub)

If you want a remote DLQ (for example, S3), provide a custom `DeadLetterQueue`
implementation and wire it into your own `FeederFactory` (for example, a
forked `SparkFeedConnectorAssembler` or a small builder around
`QueueingFeederFactory`).

This module includes a minimal, dependency-free stub you can adapt:

```java
S3DeadLetterQueue.S3Writer writer = (bucket, key, op, detail, error) -> {
  // TODO: use AWS SDK or S3-compatible client to write the payload.
};

DeadLetterQueueFactory dlqFactory = () ->
  new S3DeadLetterQueue("my-bucket", "vespa-dlq/", writer);
```

If you want full control, wire it into a `QueueingFeederFactory`:

```java
QueueingFeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  new DefaultRetryPolicy(6, 200, 30_000),
  dlqFactory,
  new NoopMetrics(),
  new SystemClock(),
  256,
  30_000,
  CompletionFailurePolicy.FAIL_FAST,
  DeadLetterQueueFailurePolicy.IGNORE,
  new NoopFeedEventSink()
);

SparkFeedConnector.feed(dataset, factory, mapper);
```

## Batching

Batching only applies when the `OperationSink` implements `BatchOperationSink`.
Set `vespa.batch.size` and optionally `vespa.batch.maxWaitMs` to control batch size.
The default Vespa sink used by `SparkFeedConnectorAssembler` does **not** batch, so these
settings have no effect unless you provide a batch-capable sink.

## Local testing

```bash
mvn -pl spark-client-example -am -DskipTests package
```

Note: Spark test logging is reduced via `log4j2-test.properties` in test resources.

## E2E test (local sink)

Runs a lightweight Spark job against a local in-memory sink and the client mapper
logic. This does not require Vespa.

```bash
mvn -pl spark-client-example -am -Pe2e verify
```

## E2E test (real Vespa)

This test feeds a real Vespa endpoint, validates with a Document API GET,
executes a YQL query, and then deletes the document.
It is disabled by default and only runs with the `e2e-vespa` profile.

```bash
mvn -pl spark-client-example -am -Pe2e-vespa verify
```

Required environment variables:

```text
VESPA_ENDPOINT           (e.g., http://localhost:8080)
```

Optional environment variables:

```text
VESPA_NAMESPACE          (default: example)
VESPA_DOCUMENT_TYPE      (default: example_doc)
VESPA_DOC_ID             (default: doc-1)
VESPA_E2E_TIMEOUT_MS     (default: 20000)
VESPA_BEARER_TOKEN       (optional; used for auth header)
VESPA_MTLS_CERT          (optional; PEM cert)
VESPA_MTLS_KEY           (optional; PEM key)
```

If the endpoint is HTTPS, the test requires either `VESPA_BEARER_TOKEN` or
`VESPA_MTLS_CERT` + `VESPA_MTLS_KEY`.

## Vespa Cloud testing

For Vespa Cloud (or any secured HTTPS endpoint), use either a bearer token or mTLS.
The test uses the same credentials for feed and for the Document API GET.

### Quickstart (Vespa Cloud)

```bash
export VESPA_ENDPOINT="https://your-tenant.your-region.vespa.oath.cloud"
export VESPA_BEARER_TOKEN="your-token-here"
mvn -pl spark-client-example -am -Pe2e-vespa verify
```

### Bearer token

If you want to use bearer tokens, you must:
1) Create the token in the Vespa Cloud console, and
2) Configure token auth in `services.xml` under `<clients>` for your container cluster.
See the Vespa security guide for token setup details.

Then set `VESPA_BEARER_TOKEN` to authenticate both feed and GET:

```bash
export VESPA_BEARER_TOKEN="your-token-here"
VESPA_ENDPOINT=https://your-endpoint mvn -pl spark-client-example -am -Pe2e-vespa verify
```

The test will send `Authorization: Bearer <token>` on the Document API GET and
use the same token for the feed client.

### mTLS (PEM cert + key)

Provide the PEM files Vespa Cloud generated:

```bash
VESPA_MTLS_CERT=/path/to/cert.pem \
VESPA_MTLS_KEY=/path/to/key.pem \
VESPA_ENDPOINT=https://your-endpoint mvn -pl spark-client-example -am -Pe2e-vespa verify
```

## Local Vespa (Docker) setup

This module includes a minimal application package under `spark-client-example/vespa-app`.

```bash
docker run --rm -d --name vespa -p 8080:8080 -p 19071:19071 vespaengine/vespa
docker cp spark-client-example/vespa-app vespa:/vespa-app
docker exec -it vespa sh -c "vespa deploy /vespa-app"
```

Then run:

```bash
VESPA_ENDPOINT=http://localhost:8080 mvn -pl spark-client-example -am -Pe2e-vespa verify
```

## Creating another client module

Recommended steps:

1. Copy the `spark-client-example/` module to a new module name (e.g., `kafka-client-example/`).
2. Update the artifactId/name in the new module `pom.xml`.
3. Add the new module to the root `pom.xml` `<modules>` list.
4. Implement client-specific mappers and configuration keys under the new module.
5. Provide a client-specific README with:
   - Required properties/config keys
   - Example `SparkFeedConnector` usage
   - E2E test command

Build just the new module:

```bash
mvn -pl client-acme -DskipTests package
```
