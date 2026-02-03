package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.CompletionFailurePolicy;
import ai.vespa.example.feed.core.api.CircuitBreakerConfig;
import ai.vespa.example.feed.core.api.DeadLetterQueueFailurePolicy;
import ai.vespa.example.feed.core.api.DeadLetterQueueFactory;
import ai.vespa.example.feed.core.api.ErrorReporter;
import ai.vespa.example.feed.core.api.FeedEventSink;
import ai.vespa.example.feed.core.api.FeederFactory;
import ai.vespa.example.feed.core.api.Metrics;
import ai.vespa.example.feed.core.api.OperationSinkFactory;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import ai.vespa.example.feed.core.impl.*;
import ai.vespa.example.feed.impl.vespa.ConditionNotMetPolicy;
import ai.vespa.example.feed.impl.vespa.ResultClassifier;
import ai.vespa.example.feed.impl.vespa.VespaAuth;
import ai.vespa.example.feed.impl.vespa.VespaFeedClientAdapter;
import ai.vespa.feed.client.OperationParameters;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Properties;

public final class SparkFeedConnectorAssembler {
    private SparkFeedConnectorAssembler() {}

    public static FeederFactory buildFactory(Properties properties) throws ConfigurationException {
        return buildFactory(buildConfig(properties));
    }

    public static SparkFeedConnectorConfig buildConfig(Properties properties) throws ConfigurationException {
        if (properties == null) throw new ConfigurationException("properties must not be null");

        String endpointRaw = required(properties, SparkFeedConnectorConfigKeys.ENDPOINT);
        SparkFeedConnectorConfig.Builder builder = SparkFeedConnectorConfig.builder(URI.create(endpointRaw));

        String certPath = properties.getProperty(SparkFeedConnectorConfigKeys.AUTH_CERT_PATH);
        String keyPath = properties.getProperty(SparkFeedConnectorConfigKeys.AUTH_KEY_PATH);
        if (certPath != null || keyPath != null) {
            builder.mtls(certPath, keyPath);
        }

        String token = properties.getProperty(SparkFeedConnectorConfigKeys.AUTH_TOKEN);
        if (token != null) {
            builder.token(token);
        }

        String dlqPath = properties.getProperty(SparkFeedConnectorConfigKeys.DLQ_QUEUE_PATH);
        if (dlqPath != null && !dlqPath.isBlank()) {
            builder.dlqPath(dlqPath);
        }
        builder.dlqBuffering(
                intProperty(properties, SparkFeedConnectorConfigKeys.DLQ_FLUSH_EVERY_N, 1),
                longProperty(properties, SparkFeedConnectorConfigKeys.DLQ_FLUSH_INTERVAL_MS, 0)
        );

        builder.queueCapacity(intProperty(properties,
                SparkFeedConnectorConfigKeys.QUEUE_CAPACITY,
                50_000));

        builder.retryPolicy(
                intProperty(properties, SparkFeedConnectorConfigKeys.RETRY_MAX_RETRIES, 6),
                longProperty(properties, SparkFeedConnectorConfigKeys.RETRY_BASE_BACKOFF_MS, 200),
                longProperty(properties, SparkFeedConnectorConfigKeys.RETRY_MAX_BACKOFF_MS, 30_000)
        );
        builder.completionRetryPolicy(
                intProperty(properties, SparkFeedConnectorConfigKeys.COMPLETION_RETRY_MAX_RETRIES, 0),
                longProperty(properties, SparkFeedConnectorConfigKeys.COMPLETION_RETRY_BASE_BACKOFF_MS, 200),
                longProperty(properties, SparkFeedConnectorConfigKeys.COMPLETION_RETRY_MAX_BACKOFF_MS, 30_000)
        );
        builder.circuitBreaker(
                intProperty(properties, SparkFeedConnectorConfigKeys.CIRCUIT_FAILURE_THRESHOLD, 5),
                longProperty(properties, SparkFeedConnectorConfigKeys.CIRCUIT_OPEN_DURATION_MS, 5_000)
        );

        builder.maxInFlight(intProperty(properties, SparkFeedConnectorConfigKeys.MAX_IN_FLIGHT, 0));
        builder.closeTimeoutMs(longProperty(properties, SparkFeedConnectorConfigKeys.CLOSE_TIMEOUT_MS, 0));
        builder.completionFailurePolicy(properties.getProperty(SparkFeedConnectorConfigKeys.COMPLETION_FAILURE_POLICY));
        builder.dlqFailurePolicy(properties.getProperty(SparkFeedConnectorConfigKeys.DLQ_FAILURE_POLICY));
        builder.conditionNotMetPolicy(properties.getProperty(SparkFeedConnectorConfigKeys.RESULT_CONDITION_NOT_MET_POLICY));
        builder.eventSink(properties.getProperty(SparkFeedConnectorConfigKeys.EVENT_SINK));
        builder.errorReporter(properties.getProperty(SparkFeedConnectorConfigKeys.ERROR_REPORTER));
        builder.metrics(properties.getProperty(SparkFeedConnectorConfigKeys.METRICS));

        String timeoutMs = properties.getProperty(SparkFeedConnectorConfigKeys.OPERATION_TIMEOUT_MS);
        if (timeoutMs != null && !timeoutMs.isBlank()) {
            builder.operationTimeoutMs(longProperty(properties, SparkFeedConnectorConfigKeys.OPERATION_TIMEOUT_MS, 0));
        }
        String route = properties.getProperty(SparkFeedConnectorConfigKeys.OPERATION_ROUTE);
        if (route != null && !route.isBlank()) {
            builder.operationRoute(route);
        }
        String traceLevel = properties.getProperty(SparkFeedConnectorConfigKeys.OPERATION_TRACELEVEL);
        if (traceLevel != null && !traceLevel.isBlank()) {
            builder.operationTraceLevel(intProperty(properties, SparkFeedConnectorConfigKeys.OPERATION_TRACELEVEL, 0));
        }
        builder.batchSize(intProperty(properties, SparkFeedConnectorConfigKeys.BATCH_SIZE, 1));
        builder.batchMaxWaitMs(longProperty(properties, SparkFeedConnectorConfigKeys.BATCH_MAX_WAIT_MS, 0));

        return builder.build();
    }

    public static FeederFactory buildFactory(SparkFeedConnectorConfig config) throws ConfigurationException {
        if (config == null) throw new ConfigurationException("SparkFeedConnectorConfig must not be null");
        validate(config);

        return new ConfigBackedFeederFactory(config);
    }

    private static QueueingFeederFactory buildQueueingFactory(SparkFeedConnectorConfig config) throws ConfigurationException {
        ResultClassifier classifier = ResultClassifier.forConditionNotMet(
                parseConditionNotMetPolicy(config.conditionNotMetPolicy())
        );
        ErrorReporter errorReporter = parseErrorReporter(config.errorReporter());
        Metrics metrics = parseMetrics(config.metrics());
        OperationParameters parameters = buildOperationParameters(config);
        OperationSinkFactory sinkFactory = () -> new VespaFeedClientAdapter(
                config.endpoint(),
                buildAuth(config),
                classifier,
                parameters
        );

        return new QueueingFeederFactory(
                config.queueCapacity(),
                sinkFactory,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(config.maxRetries(), config.baseBackoffMs(), config.maxBackoffMs()),
                buildDeadLetterQueueFactory(config, errorReporter),
                metrics,
                new SystemClock(),
                config.maxInFlight(),
                config.closeTimeoutMs(),
                parseCompletionFailurePolicy(config.completionFailurePolicy()),
                parseDlqFailurePolicy(config.dlqFailurePolicy()),
                parseEventSink(config.eventSink()),
                config.completionMaxRetries() > 0
                        ? new DefaultRetryPolicy(config.completionMaxRetries(),
                        config.completionBaseBackoffMs(), config.completionMaxBackoffMs())
                        : null,
                new CircuitBreakerConfig(config.circuitFailureThreshold(), config.circuitOpenDurationMs()),
                config.batchSize(),
                config.batchMaxWaitMs(),
                errorReporter
        );
    }

    private static final class ConfigBackedFeederFactory implements FeederFactory, java.io.Serializable {
        private final SparkFeedConnectorConfig config;

        private ConfigBackedFeederFactory(SparkFeedConnectorConfig config) {
            this.config = config;
        }

        @Override
        public ai.vespa.example.feed.core.api.Feeder create() throws ConfigurationException {
            return buildQueueingFactory(config).create();
        }
    }

    private static void validate(SparkFeedConnectorConfig config) throws ConfigurationException {
        if (config.endpoint() == null) {
            throw new ConfigurationException("endpoint must not be null");
        }
        boolean hasToken = config.token() != null && !config.token().isBlank();
        boolean hasCert = config.certificatePath() != null && !config.certificatePath().isBlank();
        boolean hasKey = config.privateKeyPath() != null && !config.privateKeyPath().isBlank();
        if (hasToken && (hasCert || hasKey)) {
            throw new ConfigurationException("token auth and mTLS cannot both be set");
        }
        if (hasCert ^ hasKey) {
            throw new ConfigurationException("mTLS requires both certificate and private key paths");
        }
        if (config.queueCapacity() <= 0) {
            throw new ConfigurationException("queueCapacity must be > 0");
        }
        if (config.dlqFlushEveryN() < 1) {
            throw new ConfigurationException("dlqFlushEveryN must be >= 1");
        }
        if (config.dlqFlushIntervalMs() < 0) {
            throw new ConfigurationException("dlqFlushIntervalMs must be >= 0");
        }
        if (config.maxRetries() < 0) {
            throw new ConfigurationException("maxRetries must be >= 0");
        }
        if (config.baseBackoffMs() < 0 || config.maxBackoffMs() < 0) {
            throw new ConfigurationException("backoff values must be >= 0");
        }
        if (config.baseBackoffMs() > config.maxBackoffMs()) {
            throw new ConfigurationException("baseBackoffMs must be <= maxBackoffMs");
        }
        if (config.completionMaxRetries() < 0) {
            throw new ConfigurationException("completionMaxRetries must be >= 0");
        }
        if (config.completionBaseBackoffMs() < 0 || config.completionMaxBackoffMs() < 0) {
            throw new ConfigurationException("completion backoff values must be >= 0");
        }
        if (config.completionBaseBackoffMs() > config.completionMaxBackoffMs()) {
            throw new ConfigurationException("completionBaseBackoffMs must be <= completionMaxBackoffMs");
        }
        if (config.circuitFailureThreshold() < 0) {
            throw new ConfigurationException("circuit failureThreshold must be >= 0");
        }
        if (config.circuitOpenDurationMs() < 0) {
            throw new ConfigurationException("circuit openDurationMs must be >= 0");
        }
        if ((config.circuitFailureThreshold() == 0) ^ (config.circuitOpenDurationMs() == 0)) {
            throw new ConfigurationException("circuit failureThreshold and openDurationMs must both be set or both be 0");
        }
        if (config.maxInFlight() < 0) {
            throw new ConfigurationException("maxInFlight must be >= 0");
        }
        if (config.closeTimeoutMs() < 0) {
            throw new ConfigurationException("closeTimeoutMs must be >= 0");
        }
        if (config.batchSize() < 1) {
            throw new ConfigurationException("batchSize must be >= 1");
        }
        if (config.batchMaxWaitMs() < 0) {
            throw new ConfigurationException("batchMaxWaitMs must be >= 0");
        }
        if (config.operationTimeoutMs() != null && config.operationTimeoutMs() < 0) {
            throw new ConfigurationException("operationTimeoutMs must be >= 0");
        }
        if (config.operationTraceLevel() != null && config.operationTraceLevel() < 0) {
            throw new ConfigurationException("operationTraceLevel must be >= 0");
        }
        parseCompletionFailurePolicy(config.completionFailurePolicy());
        parseDlqFailurePolicy(config.dlqFailurePolicy());
        parseConditionNotMetPolicy(config.conditionNotMetPolicy());
        parseEventSink(config.eventSink());
        parseErrorReporter(config.errorReporter());
        parseMetrics(config.metrics());
    }

    private static VespaAuth buildAuth(SparkFeedConnectorConfig config) {
        if (config.certificatePath() != null || config.privateKeyPath() != null) {
            return VespaAuth.mTLS(config.certificatePath(), config.privateKeyPath());
        }
        if (config.token() != null) {
            return VespaAuth.token(config.token());
        }
        return VespaAuth.none();
    }

    private static DeadLetterQueueFactory buildDeadLetterQueueFactory(SparkFeedConnectorConfig config,
                                                                      ErrorReporter errorReporter) {
        String dlqPath = config.dlqPath();
        if (dlqPath == null || dlqPath.isBlank()) {
            return NoopDeadLetterQueue::new;
        }
        return () -> {
            try {
                return new LocalFileDeadLetterQueue(
                        Paths.get(dlqPath),
                        true,
                        config.dlqFlushEveryN(),
                        config.dlqFlushIntervalMs(),
                        errorReporter
                );
            } catch (IOException e) {
                throw new ConfigurationException("Failed to create DLQ at path: " + dlqPath, e);
            }
        };
    }

    private static String required(Properties properties, String key) throws ConfigurationException {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new ConfigurationException("Missing required property: " + key);
        }
        return value;
    }

    private static int intProperty(Properties properties, String key, int defaultValue)
            throws ConfigurationException {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) return defaultValue;
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new ConfigurationException("Invalid int for " + key + ": " + raw, e);
        }
    }

    private static long longProperty(Properties properties, String key, long defaultValue)
            throws ConfigurationException {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) return defaultValue;
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new ConfigurationException("Invalid long for " + key + ": " + raw, e);
        }
    }

    private static CompletionFailurePolicy parseCompletionFailurePolicy(String raw) throws ConfigurationException {
        if (raw == null || raw.isBlank()) {
            return CompletionFailurePolicy.FAIL_FAST;
        }
        String normalized = raw.trim().toUpperCase().replace('-', '_');
        try {
            return CompletionFailurePolicy.valueOf(normalized);
        } catch (IllegalArgumentException e) {
        throw new ConfigurationException("Invalid completion failure policy: " + raw, e);
        }
    }

    private static DeadLetterQueueFailurePolicy parseDlqFailurePolicy(String raw) throws ConfigurationException {
        if (raw == null || raw.isBlank()) {
            return DeadLetterQueueFailurePolicy.IGNORE;
        }
        String normalized = raw.trim().toUpperCase().replace('-', '_');
        try {
            return DeadLetterQueueFailurePolicy.valueOf(normalized);
        } catch (IllegalArgumentException e) {
            throw new ConfigurationException("Invalid DLQ failure policy: " + raw, e);
        }
    }

    private static ConditionNotMetPolicy parseConditionNotMetPolicy(String raw) throws ConfigurationException {
        if (raw == null || raw.isBlank()) {
            return ConditionNotMetPolicy.FAIL;
        }
        String normalized = raw.trim().toUpperCase().replace('-', '_');
        try {
            return ConditionNotMetPolicy.valueOf(normalized);
        } catch (IllegalArgumentException e) {
            throw new ConfigurationException("Invalid conditionNotMet policy: " + raw, e);
        }
    }

    private static FeedEventSink parseEventSink(String raw) throws ConfigurationException {
        if (raw == null || raw.isBlank()) {
            return new SystemErrFeedEventSink();
        }
        String normalized = raw.trim().toLowerCase();
        if ("stderr".equals(normalized)) {
            return new SystemErrFeedEventSink();
        }
        if ("noop".equals(normalized)) {
            return new NoopFeedEventSink();
        }
        if ("jul".equals(normalized) || "java".equals(normalized) || "jdk".equals(normalized)) {
            return new JulFeedEventSink();
        }
        if ("slf4j".equals(normalized)) {
            return new Slf4jFeedEventSink();
        }
        throw new ConfigurationException("Invalid event sink: " + raw + " (use 'stderr', 'noop', 'jul', or 'slf4j')");
    }

    private static ErrorReporter parseErrorReporter(String raw) throws ConfigurationException {
        if (raw == null || raw.isBlank()) {
            return new SystemErrErrorReporter();
        }
        String normalized = raw.trim().toLowerCase();
        if ("stderr".equals(normalized)) {
            return new SystemErrErrorReporter();
        }
        if ("noop".equals(normalized)) {
            return (message, error) -> {};
        }
        if ("slf4j".equals(normalized)) {
            return new Slf4jErrorReporter();
        }
        throw new ConfigurationException("Invalid error reporter: " + raw + " (use 'stderr', 'noop', or 'slf4j')");
    }

    private static Metrics parseMetrics(String raw) throws ConfigurationException {
        if (raw == null || raw.isBlank()) {
            return new NoopMetrics();
        }
        String normalized = raw.trim().toLowerCase();
        if ("noop".equals(normalized)) {
            return new NoopMetrics();
        }
        if ("stdout".equals(normalized)) {
            return new StdoutMetrics();
        }
        if ("slf4j".equals(normalized)) {
            return new Slf4jMetrics();
        }
        throw new ConfigurationException("Invalid metrics: " + raw + " (use 'noop', 'stdout', or 'slf4j')");
    }

    private static OperationParameters buildOperationParameters(SparkFeedConnectorConfig config) {
        OperationParameters params = OperationParameters.empty();
        if (config.operationTimeoutMs() != null && config.operationTimeoutMs() > 0) {
            params = params.timeout(Duration.ofMillis(config.operationTimeoutMs()));
        }
        if (config.operationRoute() != null && !config.operationRoute().isBlank()) {
            params = params.route(config.operationRoute());
        }
        if (config.operationTraceLevel() != null && config.operationTraceLevel() >= 0) {
            params = params.tracelevel(config.operationTraceLevel());
        }
        return params;
    }
}
