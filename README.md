# Vespa Feed Connector

Status: public playground repo. `core` and `spark` aim for stability, but there are
no backward-compatibility guarantees.
License: Apache-2.0.

## Table of contents

- [Modules](#modules)
- [Requirements and compatibility](#requirements-and-compatibility)
- [Versioning and API stability](#versioning-and-api-stability)
- [Hello feed (no Spark)](#hello-feed-no-spark)
- [Core usage (no Spark dependency)](#core-usage-no-spark-dependency)
- [Handling conditionNotMet](#handling-conditionnotmet)
- [Integrate with Spark](#integrate-with-spark)
- [Scaling guidance](#scaling-guidance)
- [Failure semantics](#failure-semantics)
- [Retry configuration](#retry-configuration)
- [Operational safety defaults (spark-client-example)](#operational-safety-defaults-spark-client-example)
- [Metrics and events](#metrics-and-events)
- [Troubleshooting](#troubleshooting)
- [Queueing feeder logic flow (non-technical)](#queueing-feeder-logic-flow-non-technical)
- [Local dead-letter queue (dev/debug)](#local-dead-letter-queue-devdebug)
- [Mapping external messages to Vespa JSON](#mapping-external-messages-to-vespa-json)
- [Local E2E (no Vespa)](#local-e2e-no-vespa)
- [Local testing](#local-testing)
- [Local install (for inter-module builds)](#local-install-for-inter-module-builds)
- [Coverage](#coverage)
- [Fat JAR guidance (Spark apps)](#fat-jar-guidance-spark-apps)
- [Project status](#project-status)
- [Local E2E (spark client example)](#local-e2e-spark-client-example)
- [E2E with Vespa (spark client example)](#e2e-with-vespa-spark-client-example)

## Modules

- `core/` — Vespa client + auth, queueing feeder, retry/DLQ, errors, and core interfaces.
- `spark/` — Spark adapter with `SparkFeedConnector` only (no assembly logic).
- `spark-client-example/` — Reference client module for Spark assembly/config/mappers (not a supported API).
  - Future connectors should ship a matching spark client example module for their integration layer.
  - For Spark-based clients, copy this module and customize config/mappers.

## Requirements and compatibility

- Java 17+ (Spark local tests require JVM module exports configured in the parent POM).
- Spark 3.x for the `spark` module examples/tests.
- Tested with JDK 17/21, Spark 3.x (local), and Vespa feed client 8.x.

## Versioning and API stability

- Semantic versioning: breaking changes bump the major version.
- `core` and `spark` are the supported surfaces; changes in `impl` or `spark-client-example`
  are not guaranteed to be backward compatible.
- `impl` packages are internal and may change without notice.
- `spark-client-example` is a reference module (not a supported API surface).
  - Use `spark-client-example` for guidance only; do not depend on its classes in production.

## Hello feed (no Spark)

Smallest end‑to‑end usage pattern: build a feeder, enqueue a few ops,
then `close()` to drain and surface any failures.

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

## Core usage (no Spark dependency)

### What you must provide

At minimum, your application needs to supply:

- A `FeedOperationMapper<T>` (or direct `FeedOperation` creation) to translate input data.
- A DLQ choice (`NoopDeadLetterQueue` for dev or a real `DeadLetterQueue` for prod).
- Metrics/event sinks appropriate for your environment (for local dev: `StdoutMetrics` +
  `SystemErrFeedEventSink`; for minimal wiring: `NoopMetrics` + `NoopFeedEventSink`).

Optional but common:
- Custom retry/backoff policy and after-accept failure policy.
- A custom `OperationSink`/`OperationSinkFactory` if you are not using the Vespa client.

### Local dev wiring (recommended for local testing)

```java
URI endpoint = URI.create("http://localhost:8080");
RetryPolicy submitRetry = new DefaultRetryPolicy(6, 200, 30_000);
RetryPolicy completionRetry = new DefaultRetryPolicy(0, 200, 30_000); // 0 disables
CircuitBreakerConfig breaker = new CircuitBreakerConfig(5, 5_000);

FeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  submitRetry,
  () -> new LocalFileDeadLetterQueue(Paths.get("build/dlq.txt")),
  new StdoutMetrics(),
  new SystemClock(),
  256,
  30_000,
  CompletionFailurePolicy.FAIL_FAST,
  DeadLetterQueueFailurePolicy.IGNORE,
  new SystemErrFeedEventSink(),
  completionRetry,
  breaker,
  1,
  0,
  new SystemErrErrorReporter()
);
```

### Minimal starter wiring (silent defaults)

```java
URI endpoint = URI.create("http://localhost:8080");
RetryPolicy submitRetry = new DefaultRetryPolicy(6, 200, 30_000);
RetryPolicy completionRetry = new DefaultRetryPolicy(0, 200, 30_000); // 0 disables
CircuitBreakerConfig breaker = new CircuitBreakerConfig(5, 5_000);

FeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  submitRetry,
  new NoopDeadLetterQueue(),
  new NoopMetrics(),
  new SystemClock(),
  256,
  30_000,
  CompletionFailurePolicy.FAIL_FAST,
  DeadLetterQueueFailurePolicy.IGNORE,
  new NoopFeedEventSink(),
  completionRetry,
  breaker,
  1,
  0,
  new NoopErrorReporter()
);
```

Optional safeguards:

- Use the overloaded `QueueingFeederFactory` constructor to set `maxInFlight` for
  backpressure and `closeTimeoutMs` to fail fast if in-flight futures
  never complete.
- The feeder worker thread is a daemon; always `close()` to avoid dropping
  in-flight ops on JVM shutdown.
- Configure `maxBatchSize` and `batchMaxWaitMs` (batching only applies when the
  sink implements `BatchOperationSink`). The default Vespa sink does **not**
  implement batching.
- Set `CompletionFailurePolicy.DLQ_AND_CONTINUE` if you want to keep feeding after
  after-accept failures (default is fail-fast).
- The circuit breaker pauses submissions after consecutive retryable failures
  (defaults: 5 failures, 5s open). Use `CircuitBreakerConfig.disabled()` to turn it off.
- Set `DeadLetterQueueFailurePolicy.FAIL_FAST` if DLQ writes must never be dropped
  (default is best-effort).
- For conditional writes, `ResultClassifier.forConditionNotMet(...)` lets you
  ignore or retry `conditionNotMet` responses if desired.
- Provide a `FeedEventSink` if you want structured logging instead of the default
  stderr event sink.

## Handling `conditionNotMet`

Vespa may return `conditionNotMet` for conditional writes (e.g., versioned updates).
Choose one:

- `FAIL` (default): treat as non-retryable failure.
- `IGNORE`: treat as success (best-effort).
- `RETRY`: treat as retryable failure (use with a low retry limit).
- `LOG_ONLY`: log and continue.
- `DLQ_AND_CONTINUE`: write to DLQ and continue.

Recommended defaults:
- Batch backfills: `IGNORE`
- Strict consistency pipelines: `FAIL`
- Streaming with out-of-order updates: `RETRY` (keep retries low)

## Integrate with Spark

- In `foreachPartition` / `foreachBatch`, create a new `Feeder` inside the task.
  Each partition runs in its own task/JVM and cannot share a single global `Feeder`.
  Pattern:
  - create a Feeder via a factory inside the partition/task
  - map each record -> FeedOperation
  - enqueue(op)
  - close() at the end to drain + wait inflight

The Spark adapter module only provides `SparkFeedConnector` and expects you to supply a
`FeederFactory` and a `FeedOperationMapper<Row>`. Example client wiring lives in
`spark-client-example/` (see `spark-client-example/README.md`).

Important Spark requirement:
- The `FeederFactory` and `FeedOperationMapper` captured in Spark closures must be
  `Serializable`, or you must build them inside the executor task/partition.

### Manual wiring (advanced)

If you need custom components (failure classifier, retry policy, DLQ, metrics),
build your own `FeederFactory` and pass it to `SparkFeedConnector`:

```java
FeedOperationMapper<Row> mapper = new RowFeedOperationMapper("id", "json");

FeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  new DefaultRetryPolicy(6, 200, 30_000),
  new NoopDeadLetterQueue(),
  new NoopMetrics(),
  new SystemClock()
);

SparkFeedConnector.feed(dataset, factory, mapper);
```

If you need custom result handling from the Vespa feed client, supply a
`ResultClassifier` to handle `conditionNotMet` according to policy. Retryability
is determined by exception classification from client/transport errors rather
than result types.

You can also customize Vespa operation parameters (timeout/route/tracelevel):

```java
OperationParameters params = OperationParameters.empty()
  .timeout(Duration.ofSeconds(5))
  .route("default")
  .tracelevel(2);

OperationSink sink = new VespaFeedClientAdapter(endpoint, VespaAuth.none(),
  ResultClassifier.defaultClassifier(), params);
```

## Scaling guidance

- **Parallelism:** create one `Feeder` per Spark task/partition. Do not share a single feeder across executors.
- **Backpressure:** set `queueCapacity` to absorb short spikes; use `maxInFlight` to cap concurrent requests.
- **Retries:** keep `retryPolicy` counts low; prefer small backoffs when latency matters.
- **After-accept retries:** keep `completionRetryPolicy` disabled unless you can tolerate duplicates and higher tail latency.
- **Circuit breaker:** leave enabled to avoid hammering failing endpoints; tune `failureThreshold`/`openDurationMs`
  based on SLA and endpoint stability.
- **Batching:** only effective when the sink implements `BatchOperationSink`. Keep `batchSize` <= `maxInFlight`.
- **Shutdown:** set `closeTimeoutMs` to bound shutdown time; handle `FeedException` on close.

## Failure semantics

- Submit-time failures (thrown by the `OperationSink` before a future is returned) are retried
  according to `RetryPolicy`.
- After-accept failures (the returned future completes exceptionally) are **not retried**.
  They are written to the DLQ, marked as fatal, and remaining queued ops are drained to the DLQ.
- Optional after-accept retries can be enabled by providing a completion retry policy; by default this is disabled.
  When enabled, after-accept failures are retried according to that policy before applying the after-accept failure policy.
- After a fatal error is recorded, there is a small race window where one additional submit may
  start before the fatal is observed. `enqueue` will fail immediately once fatal is set.
- If a producer thread is interrupted while calling `enqueue`, it will receive `InterruptedException`.
  The feeder keeps running; callers should decide whether to retry or close.
- `enqueue` can fail while waiting for capacity during shutdown; callers should treat it as a
  best-effort acceptance check and avoid retrying blindly if duplicates are not acceptable.
- If `closeTimeoutMs` is 0 (default), `enqueue` can block indefinitely when the queue is full.
  Set a close timeout to bound shutdown behavior.
- Exception classification defaults: IO/timeouts are treated as retryable; argument/state errors
  are treated as non-retryable. Unknown runtime errors default to retryable.
- Retryability is based on client/transport exceptions, not on Vespa result types.
- Circuit breaker: after consecutive retryable failures, submissions pause for a short
  cooldown (default: 5 failures → 5s). This avoids hammering a failing endpoint.
  Behavior: **closed** → normal submits; **open** → fast-fail retryable submits; **half-open**
  → allow a probe submit (success closes, failure re-opens).
  Example triggers: cluster restart, network partition/DNS issues, TLS misconfig after rotation,
  downstream overload (timeouts/429s/5xx).

## Operational safety defaults (spark-client-example)

The reference `spark-client-example` module ships with conservative defaults:
- `maxInFlight=256` to cap concurrent requests.
- `closeTimeoutMs=30_000` to avoid indefinite shutdown waits.
- Circuit breaker enabled (5 failures, 5s open).

If you are wiring core directly, consider adopting similar defaults.

## Metrics and events

Short summary of the most useful metrics/events:

- Metrics counters:
  - `feed.submit` / `feed.success` / `feed.failure`
  - `feed.retry` / `feed.completion_retry` / `feed.completion_failure`
  - `feed.dlq`
- Events (via `FeedEventSink`):
  - `submit_failed` (submit-time error)
  - `completion_submit_failed` (after-accept failure)
  - `condition_not_met`
  - `circuit_open` / `circuit_closed`

`FeedEventSink` controls structured feed events; `ErrorReporter` handles internal/infra
errors like DLQ write/close failures and event sink emit failures (default: stderr).

Example: override `ErrorReporter` when wiring core directly:

```java
ErrorReporter errorReporter = (message, error) ->
    myLogger.error("[feed-infra] " + message, error);

FeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  new DefaultRetryPolicy(3, 200, 30_000),
  NoopDeadLetterQueue::new,
  new NoopMetrics(),
  new SystemClock(),
  256,
  30_000,
  CompletionFailurePolicy.FAIL_FAST,
  DeadLetterQueueFailurePolicy.IGNORE,
  new SystemErrFeedEventSink(),
  null,
  CircuitBreakerConfig.safeDefaults(),
  1,
  0,
  errorReporter
);
```

## Troubleshooting

- **DLQ file growing fast:** use a higher‑throughput DLQ implementation; `LocalFileDeadLetterQueue` flushes on every write by default, but supports buffering.
- **Repeated retries / slow drain:** lower `maxRetries`, shorten backoff, or enable circuit breaker with shorter open duration.
- **Feeder close hangs:** set `closeTimeoutMs` and `maxInFlight`; check for stuck futures.
- **Duplicate writes:** avoid after-accept retries or use idempotent document IDs; treat `enqueue` as best‑effort acceptance.
- **High latency spikes:** reduce `batchSize`, reduce `maxInFlight`, and ensure backoff isn’t too large.
- **JDK 21 ByteBuddy warning in tests:** Mockito inline mocks can emit dynamic agent warnings on JDK 21; tests still pass. Prefer subclass mock maker (already configured) or avoid inline mocking if you want silence.

## Queueing feeder logic flow (non-technical)

See `docs/QUEUEING_FEEDER_FLOW.md` for a plain-language description of the
queueing feeder’s behavior, including failure handling and shutdown flow.

## Retry configuration

Retry behavior is controlled by `RetryPolicy` (submit-time failures) and the optional
completion retry policy (after-accept failures). Both use the same shape:

- `maxRetries`: number of retry attempts
- `baseBackoffMs`: initial backoff
- `maxBackoffMs`: max backoff cap

Example (core wiring):

```java
RetryPolicy submitRetry = new DefaultRetryPolicy(6, 200, 30_000);
RetryPolicy completionRetry = new DefaultRetryPolicy(2, 500, 5_000); // 0 disables after-accept retries
CircuitBreakerConfig breaker = new CircuitBreakerConfig(5, 5_000);

FeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  submitRetry,
  new NoopDeadLetterQueue(),
  new NoopMetrics(),
  new SystemClock(),
  0,
  0,
  CompletionFailurePolicy.FAIL_FAST,
  DeadLetterQueueFailurePolicy.IGNORE,
  new SystemErrFeedEventSink(),
  completionRetry,
  breaker,
  1,
  0
);
```

Example (spark-client-example config):

```text
vespa.retry.maxRetries=6
vespa.retry.baseBackoffMs=200
vespa.retry.maxBackoffMs=30000
vespa.completion.retry.maxRetries=0
vespa.completion.retry.baseBackoffMs=200
vespa.completion.retry.maxBackoffMs=30000
```

Circuit breaker (optional):
- `failureThreshold`: consecutive retryable failures before opening
- `openDurationMs`: how long submissions are paused

Core example:

```java
CircuitBreakerConfig breaker = new CircuitBreakerConfig(5, 5_000);
```

Spark client example config:

```text
vespa.circuit.failure.threshold=5
vespa.circuit.open.ms=5000
```

## Local dead-letter queue (dev/debug)

For local development, you can use a file-backed DLQ:

```java
DeadLetterQueue dlq = new LocalFileDeadLetterQueue(Paths.get("build/dlq.txt"));
FeederFactory factory = new QueueingFeederFactory(
  50_000,
  () -> new VespaFeedClientAdapter(endpoint, VespaAuth.none()),
  new DefaultFailureClassifier(),
  new DefaultRetryPolicy(6, 200, 30_000),
  dlq,
  new NoopMetrics(),
  new SystemClock()
);
```

`LocalFileDeadLetterQueue` is strict by default (throws on IO errors). For best-effort
logging only, use `new LocalFileDeadLetterQueue(path, false)`.
For buffered writes, use the constructor that accepts `flushEveryN` and `flushIntervalMs`:

```java
DeadLetterQueue dlq = new LocalFileDeadLetterQueue(Paths.get("build/dlq.txt"), true, 100, 2_000);
```

If you need explicit DLQ behavior, wrap with `DeadLetterQueues.strict(...)` or
`DeadLetterQueues.bestEffort(...)`.

Note: `LocalFileDeadLetterQueue` flushes on every write for safety by default.
For high-volume failure cases, consider a custom DLQ with buffered writes or
enable buffering via the constructor that accepts `flushEveryN`/`flushIntervalMs`.


## Mapping external messages to Vespa JSON

A simple, testable approach is to keep mapping separate from feeding by using a mapper interface.
The library provides a functional mapper you can wire with lambdas:

```java
FeedOperationMapper<MyMessage> mapper = new FunctionFeedOperationMapper<>(
  msg -> FeedOperation.Type.PUT,
  msg -> "id:ns:doctype::" + msg.id(),
  msg -> msg.jsonPayload() // already-built JSON string
);

try (Feeder feeder = factory.create()) {
  for (MyMessage msg : messages) {
    FeedOperation op = mapper.map(msg);
    feeder.enqueue(op);
  }
}
```

If you want to build JSON from fields, do it inside the mapper (or wrap a JSON library there).

## Local E2E (no Vespa)

For a lightweight end-to-end check without Vespa, use a local sink that just logs
or collects operations. Example pattern:

```java
OperationSink loggingSink = new OperationSink() {
  @Override
  public CompletableFuture<Void> submit(FeedOperation op) {
    System.out.println("FEED " + op.type() + " " + op.documentId());
    return CompletableFuture.completedFuture(null);
  }
  @Override
  public void close() {}
};

FeederFactory factory = () -> new QueueingFeeder(
  new ArrayBlockingQueue<>(1000),
  loggingSink,
  new DefaultFailureClassifier(),
  new DefaultRetryPolicy(0, 0, 0),
  new NoopDeadLetterQueue(),
  new NoopMetrics(),
  new SystemClock()
);

SparkFeedConnector.feed(dataset, factory, mapper);
```

## Local testing

From the repo root:

```bash
# Core unit tests
mvn -pl core test

# Spark adapter integration test (local Spark)
mvn -pl spark test

# Stress tests (runs *IT in addition to unit tests; overrides default *IT exclude)
mvn -Pstress -pl core test

# Note: Spark test logging is reduced via `log4j2-test.properties` in test resources.

# Compile Spark adapter only
mvn -pl spark -DskipTests package

# Compile spark client example module
mvn -pl spark-client-example -am -DskipTests package

# Full build (all modules)
mvn -DskipTests package
```

## Local install (for inter-module builds)

If you build a single module that depends on sibling modules or the parent POM,
install the parent and modules to your local repository first:

```bash
mvn -N install
mvn -pl core,spark install -DskipTests
```

Then you can build the client module alone:

```bash
mvn -pl spark-client-example -am -DskipTests package
```

Notes:
- Spark integration tests require Java 17+ and rely on JVM module exports
  (`${spark.test.argLine}` in the parent POM, applied to spark/client modules).

## Coverage

Run JaCoCo reports for all modules:

```bash
mvn -Pcoverage verify
```

Reports are generated per module under `*/target/site/jacoco/index.html`.

## Fat JAR guidance (Spark apps)

This repository publishes library JARs, not fat JARs. For Spark applications,
create a fat JAR at the *application* layer (e.g., using `maven-shade-plugin`)
or use `spark-submit --packages` to pull the connector and its dependencies.
Avoid shading Spark itself (keep Spark provided).

## Project status

This repository is a **public playground/example**. APIs, configs, and defaults may change
without notice. Package namespaces intentionally use `ai.vespa.example.*` to signal
non-production use.

## Local E2E (spark client example)

Runs the spark-client-example integration test that uses a local Spark session and a
local sink (no Vespa required):

```bash
mvn -Pe2e verify
# or, just the client module:
mvn -pl spark-client-example -am -Pe2e verify
```

## E2E with Vespa (spark client example)

Runs a real Vespa-backed E2E that feeds a document and validates with a
Document API GET. Disabled by default; requires `-Pe2e-vespa`.
See `spark-client-example/README.md` for Vespa app package and environment variables.

```bash
mvn -pl spark-client-example -am -Pe2e-vespa verify
```

If your Vespa endpoint requires auth, set either:
- `VESPA_BEARER_TOKEN` for bearer auth, or
- `VESPA_MTLS_CERT` + `VESPA_MTLS_KEY` for mTLS with PEM cert/key.
If you want to use bearer tokens, you must also create the token in the Vespa Cloud console
and configure `<clients>` token entries in `services.xml` for your container cluster(s).
See `spark-client-example/README.md` for full env vars and examples.

### Token rotation (long-running jobs)

If your app runs for hours/days and tokens expire, provide a supplier:

```java
VespaAuth auth = VespaAuth.token(() -> readTokenFromVault());
OperationSink sink = new VespaFeedClientAdapter(endpoint, auth);
```

The supplier is evaluated per request. In Spark, ensure the supplier is serializable.
