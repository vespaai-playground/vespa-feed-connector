package ai.vespa.example.feed.impl.spark;

import java.io.Serializable;
import java.net.URI;
import java.util.Objects;

public final class SparkFeedConnectorConfig implements Serializable {
    private final URI endpoint;
    private final String certificatePath;
    private final String privateKeyPath;
    private final String token;
    private final int queueCapacity;
    private final int maxRetries;
    private final long baseBackoffMs;
    private final long maxBackoffMs;
    private final int completionMaxRetries;
    private final long completionBaseBackoffMs;
    private final long completionMaxBackoffMs;
    private final int circuitFailureThreshold;
    private final long circuitOpenDurationMs;
    private final String dlqPath;
    private final int dlqFlushEveryN;
    private final long dlqFlushIntervalMs;
    private final int maxInFlight;
    private final long closeTimeoutMs;
    private final String completionFailurePolicy;
    private final String dlqFailurePolicy;
    private final String conditionNotMetPolicy;
    private final String eventSink;
    private final String errorReporter;
    private final String metrics;
    private final Long operationTimeoutMs;
    private final String operationRoute;
    private final Integer operationTraceLevel;
    private final int batchSize;
    private final long batchMaxWaitMs;

    private SparkFeedConnectorConfig(Builder builder) {
        this.endpoint = builder.endpoint;
        this.certificatePath = builder.certificatePath;
        this.privateKeyPath = builder.privateKeyPath;
        this.token = builder.token;
        this.queueCapacity = builder.queueCapacity;
        this.maxRetries = builder.maxRetries;
        this.baseBackoffMs = builder.baseBackoffMs;
        this.maxBackoffMs = builder.maxBackoffMs;
        this.completionMaxRetries = builder.completionMaxRetries;
        this.completionBaseBackoffMs = builder.completionBaseBackoffMs;
        this.completionMaxBackoffMs = builder.completionMaxBackoffMs;
        this.circuitFailureThreshold = builder.circuitFailureThreshold;
        this.circuitOpenDurationMs = builder.circuitOpenDurationMs;
        this.dlqPath = builder.dlqPath;
        this.dlqFlushEveryN = builder.dlqFlushEveryN;
        this.dlqFlushIntervalMs = builder.dlqFlushIntervalMs;
        this.maxInFlight = builder.maxInFlight;
        this.closeTimeoutMs = builder.closeTimeoutMs;
        this.completionFailurePolicy = builder.completionFailurePolicy;
        this.dlqFailurePolicy = builder.dlqFailurePolicy;
        this.conditionNotMetPolicy = builder.conditionNotMetPolicy;
        this.eventSink = builder.eventSink;
        this.errorReporter = builder.errorReporter;
        this.metrics = builder.metrics;
        this.operationTimeoutMs = builder.operationTimeoutMs;
        this.operationRoute = builder.operationRoute;
        this.operationTraceLevel = builder.operationTraceLevel;
        this.batchSize = builder.batchSize;
        this.batchMaxWaitMs = builder.batchMaxWaitMs;
    }

    public static Builder builder(URI endpoint) {
        return new Builder(endpoint);
    }

    public URI endpoint() {
        return endpoint;
    }

    public String certificatePath() {
        return certificatePath;
    }

    public String privateKeyPath() {
        return privateKeyPath;
    }

    public String token() {
        return token;
    }

    public int queueCapacity() {
        return queueCapacity;
    }

    public int maxRetries() {
        return maxRetries;
    }

    public long baseBackoffMs() {
        return baseBackoffMs;
    }

    public long maxBackoffMs() {
        return maxBackoffMs;
    }

    public int completionMaxRetries() {
        return completionMaxRetries;
    }

    public long completionBaseBackoffMs() {
        return completionBaseBackoffMs;
    }

    public long completionMaxBackoffMs() {
        return completionMaxBackoffMs;
    }

    public int circuitFailureThreshold() {
        return circuitFailureThreshold;
    }

    public long circuitOpenDurationMs() {
        return circuitOpenDurationMs;
    }

    public String dlqPath() {
        return dlqPath;
    }

    public int dlqFlushEveryN() {
        return dlqFlushEveryN;
    }

    public long dlqFlushIntervalMs() {
        return dlqFlushIntervalMs;
    }

    public int maxInFlight() {
        return maxInFlight;
    }

    public long closeTimeoutMs() {
        return closeTimeoutMs;
    }

    public String completionFailurePolicy() {
        return completionFailurePolicy;
    }

    public String dlqFailurePolicy() {
        return dlqFailurePolicy;
    }

    public String conditionNotMetPolicy() {
        return conditionNotMetPolicy;
    }

    public String eventSink() {
        return eventSink;
    }

    public String errorReporter() {
        return errorReporter;
    }

    public String metrics() {
        return metrics;
    }

    public Long operationTimeoutMs() {
        return operationTimeoutMs;
    }

    public String operationRoute() {
        return operationRoute;
    }

    public Integer operationTraceLevel() {
        return operationTraceLevel;
    }

    public int batchSize() {
        return batchSize;
    }

    public long batchMaxWaitMs() {
        return batchMaxWaitMs;
    }

    public static final class Builder implements Serializable {
        private final URI endpoint;
        private String certificatePath;
        private String privateKeyPath;
        private String token;
        private int queueCapacity = 50_000;
        private int maxRetries = 6;
        private long baseBackoffMs = 200;
        private long maxBackoffMs = 30_000;
        private int completionMaxRetries = 0;
        private long completionBaseBackoffMs = 200;
        private long completionMaxBackoffMs = 30_000;
        private int circuitFailureThreshold = 5;
        private long circuitOpenDurationMs = 5_000;
        private String dlqPath;
        private int dlqFlushEveryN = 1;
        private long dlqFlushIntervalMs = 0;
        private int maxInFlight = 256;
        private long closeTimeoutMs = 30_000;
        private String completionFailurePolicy = "FAIL_FAST";
        private String dlqFailurePolicy = "IGNORE";
        private String conditionNotMetPolicy = "FAIL";
        private String eventSink = "stderr";
        private String errorReporter = "stderr";
        private String metrics = "noop";
        private Long operationTimeoutMs;
        private String operationRoute;
        private Integer operationTraceLevel;
        private int batchSize = 1;
        private long batchMaxWaitMs = 0;

        private Builder(URI endpoint) {
            this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        }

        public Builder mtls(String certificatePath, String privateKeyPath) {
            this.certificatePath = certificatePath;
            this.privateKeyPath = privateKeyPath;
            return this;
        }

        public Builder token(String token) {
            this.token = token;
            return this;
        }

        public Builder queueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
            return this;
        }

        public Builder retryPolicy(int maxRetries, long baseBackoffMs, long maxBackoffMs) {
            this.maxRetries = maxRetries;
            this.baseBackoffMs = baseBackoffMs;
            this.maxBackoffMs = maxBackoffMs;
            return this;
        }

        public Builder completionRetryPolicy(int maxRetries, long baseBackoffMs, long maxBackoffMs) {
            this.completionMaxRetries = maxRetries;
            this.completionBaseBackoffMs = baseBackoffMs;
            this.completionMaxBackoffMs = maxBackoffMs;
            return this;
        }

        public Builder circuitBreaker(int failureThreshold, long openDurationMs) {
            this.circuitFailureThreshold = failureThreshold;
            this.circuitOpenDurationMs = openDurationMs;
            return this;
        }

        public Builder dlqPath(String dlqPath) {
            this.dlqPath = dlqPath;
            return this;
        }

        public Builder dlqBuffering(int flushEveryN, long flushIntervalMs) {
            this.dlqFlushEveryN = flushEveryN;
            this.dlqFlushIntervalMs = flushIntervalMs;
            return this;
        }

        public Builder maxInFlight(int maxInFlight) {
            this.maxInFlight = maxInFlight;
            return this;
        }

        public Builder closeTimeoutMs(long closeTimeoutMs) {
            this.closeTimeoutMs = closeTimeoutMs;
            return this;
        }

        public Builder completionFailurePolicy(String completionFailurePolicy) {
            this.completionFailurePolicy = completionFailurePolicy;
            return this;
        }

        public Builder dlqFailurePolicy(String dlqFailurePolicy) {
            this.dlqFailurePolicy = dlqFailurePolicy;
            return this;
        }

        public Builder conditionNotMetPolicy(String conditionNotMetPolicy) {
            this.conditionNotMetPolicy = conditionNotMetPolicy;
            return this;
        }

        public Builder eventSink(String eventSink) {
            this.eventSink = eventSink;
            return this;
        }

        public Builder errorReporter(String errorReporter) {
            this.errorReporter = errorReporter;
            return this;
        }

        public Builder metrics(String metrics) {
            this.metrics = metrics;
            return this;
        }

        public Builder operationTimeoutMs(Long operationTimeoutMs) {
            this.operationTimeoutMs = operationTimeoutMs;
            return this;
        }

        public Builder operationRoute(String operationRoute) {
            this.operationRoute = operationRoute;
            return this;
        }

        public Builder operationTraceLevel(Integer operationTraceLevel) {
            this.operationTraceLevel = operationTraceLevel;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder batchMaxWaitMs(long batchMaxWaitMs) {
            this.batchMaxWaitMs = batchMaxWaitMs;
            return this;
        }

        public SparkFeedConnectorConfig build() {
            return new SparkFeedConnectorConfig(this);
        }
    }
}
