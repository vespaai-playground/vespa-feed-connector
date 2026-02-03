package ai.vespa.example.feed.impl.spark;

public final class SparkFeedConnectorConfigKeys {
    private SparkFeedConnectorConfigKeys() {}

    public static final String ENDPOINT = "vespa.endpoint";
    public static final String AUTH_TOKEN = "vespa.auth.token";
    public static final String AUTH_CERT_PATH = "vespa.auth.certPath";
    public static final String AUTH_KEY_PATH = "vespa.auth.keyPath";
    public static final String QUEUE_CAPACITY = "vespa.queue.capacity";
    public static final String RETRY_MAX_RETRIES = "vespa.retry.maxRetries";
    public static final String RETRY_BASE_BACKOFF_MS = "vespa.retry.baseBackoffMs";
    public static final String RETRY_MAX_BACKOFF_MS = "vespa.retry.maxBackoffMs";
    public static final String COMPLETION_RETRY_MAX_RETRIES = "vespa.completion.retry.maxRetries";
    public static final String COMPLETION_RETRY_BASE_BACKOFF_MS = "vespa.completion.retry.baseBackoffMs";
    public static final String COMPLETION_RETRY_MAX_BACKOFF_MS = "vespa.completion.retry.maxBackoffMs";
    public static final String CIRCUIT_FAILURE_THRESHOLD = "vespa.circuit.failure.threshold";
    public static final String CIRCUIT_OPEN_DURATION_MS = "vespa.circuit.open.ms";
    public static final String DLQ_QUEUE_PATH = "vespa.dlq.queue.path";
    public static final String DLQ_FLUSH_EVERY_N = "vespa.dlq.flush.every";
    public static final String DLQ_FLUSH_INTERVAL_MS = "vespa.dlq.flush.interval.ms";
    public static final String MAX_IN_FLIGHT = "vespa.inflight.max";
    public static final String CLOSE_TIMEOUT_MS = "vespa.close.timeout.ms";
    public static final String COMPLETION_FAILURE_POLICY = "vespa.completion.failure.policy";
    public static final String DLQ_FAILURE_POLICY = "vespa.dlq.failure.policy";
    public static final String RESULT_CONDITION_NOT_MET_POLICY = "vespa.result.conditionNotMet";
    public static final String EVENT_SINK = "vespa.event.sink";
    public static final String ERROR_REPORTER = "vespa.error.reporter";
    public static final String METRICS = "vespa.metrics";
    public static final String OPERATION_TIMEOUT_MS = "vespa.operation.timeout.ms";
    public static final String OPERATION_ROUTE = "vespa.operation.route";
    public static final String OPERATION_TRACELEVEL = "vespa.operation.tracelevel";
    public static final String BATCH_SIZE = "vespa.batch.size";
    public static final String BATCH_MAX_WAIT_MS = "vespa.batch.maxWaitMs";

    public static final String MAPPER_ID_COLUMN = "vespa.mapper.id.column";
    public static final String MAPPER_ID_PREFIX = "vespa.mapper.id.prefix";
    public static final String MAPPER_NAMESPACE = "vespa.mapper.namespace";
    public static final String MAPPER_DOCUMENT_TYPE = "vespa.mapper.documentType";
    public static final String MAPPER_JSON_COLUMN = "vespa.mapper.json.column";
    public static final String MAPPER_TYPE_COLUMN = "vespa.mapper.type.column";
    public static final String MAPPER_DEFAULT_TYPE = "vespa.mapper.default.type";
}
