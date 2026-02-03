package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.*;
import ai.vespa.example.feed.core.errors.ConfigurationException;

import java.util.concurrent.ArrayBlockingQueue;

public class QueueingFeederFactory implements FeederFactory {
    private final int queueCapacity;
    private final OperationSinkFactory sinkFactory;
    private final FailureClassifier classifier;
    private final RetryPolicy retryPolicy;
    private final RetryPolicy completionRetryPolicy;
    private final CircuitBreakerConfig circuitBreakerConfig;
    private final DeadLetterQueueFactory dlqFactory;
    private final Metrics metrics;
    private final Clock clock;
    private final int maxInFlight;
    private final long closeTimeoutMs;
    private final CompletionFailurePolicy completionFailurePolicy;
    private final DeadLetterQueueFailurePolicy dlqFailurePolicy;
    private final FeedEventSink eventSink;
    private final ErrorReporter errorReporter;
    private final int maxBatchSize;
    private final long batchMaxWaitMs;

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock
    ) {
        this(queueCapacity, sinkFactory, classifier, retryPolicy, dlqFactory, metrics, clock, 0, 0,
                CompletionFailurePolicy.FAIL_FAST, DeadLetterQueueFailurePolicy.IGNORE, new SystemErrFeedEventSink(),
                null, null, 1, 0, null);
    }

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs
    ) {
        this(queueCapacity, sinkFactory, classifier, retryPolicy, dlqFactory, metrics, clock, maxInFlight,
                closeTimeoutMs, CompletionFailurePolicy.FAIL_FAST, DeadLetterQueueFailurePolicy.IGNORE,
                new SystemErrFeedEventSink(), null, null, 1, 0, null);
    }

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs,
            CompletionFailurePolicy completionFailurePolicy,
            DeadLetterQueueFailurePolicy dlqFailurePolicy
    ) {
        this(queueCapacity, sinkFactory, classifier, retryPolicy, dlqFactory, metrics, clock, maxInFlight,
                closeTimeoutMs, completionFailurePolicy, dlqFailurePolicy, new SystemErrFeedEventSink(), null, null, 1, 0, null);
    }

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs,
            CompletionFailurePolicy completionFailurePolicy,
            DeadLetterQueueFailurePolicy dlqFailurePolicy,
            FeedEventSink eventSink
    ) {
        this(queueCapacity, sinkFactory, classifier, retryPolicy, dlqFactory, metrics, clock, maxInFlight,
                closeTimeoutMs, completionFailurePolicy, dlqFailurePolicy, eventSink, null, null, 1, 0, null);
    }

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs,
            CompletionFailurePolicy completionFailurePolicy,
            DeadLetterQueueFailurePolicy dlqFailurePolicy,
            FeedEventSink eventSink,
            int maxBatchSize,
            long batchMaxWaitMs
    ) {
        this(queueCapacity, sinkFactory, classifier, retryPolicy, dlqFactory, metrics, clock, maxInFlight,
                closeTimeoutMs, completionFailurePolicy, dlqFailurePolicy, eventSink, null, null, maxBatchSize, batchMaxWaitMs, null);
    }

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs,
            CompletionFailurePolicy completionFailurePolicy,
            DeadLetterQueueFailurePolicy dlqFailurePolicy,
            FeedEventSink eventSink,
            RetryPolicy completionRetryPolicy,
            CircuitBreakerConfig circuitBreakerConfig,
            int maxBatchSize,
            long batchMaxWaitMs
    ) {
        this(queueCapacity, sinkFactory, classifier, retryPolicy, dlqFactory, metrics, clock, maxInFlight, closeTimeoutMs,
                completionFailurePolicy, dlqFailurePolicy, eventSink, completionRetryPolicy, circuitBreakerConfig,
                maxBatchSize, batchMaxWaitMs, null);
    }

    public QueueingFeederFactory(
            int queueCapacity,
            OperationSinkFactory sinkFactory,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueueFactory dlqFactory,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs,
            CompletionFailurePolicy completionFailurePolicy,
            DeadLetterQueueFailurePolicy dlqFailurePolicy,
            FeedEventSink eventSink,
            RetryPolicy completionRetryPolicy,
            CircuitBreakerConfig circuitBreakerConfig,
            int maxBatchSize,
            long batchMaxWaitMs,
            ErrorReporter errorReporter
    ) {
        this.queueCapacity = queueCapacity;
        this.sinkFactory = sinkFactory;
        this.classifier = classifier;
        this.retryPolicy = retryPolicy;
        this.completionRetryPolicy = completionRetryPolicy;
        this.circuitBreakerConfig = circuitBreakerConfig == null
                ? CircuitBreakerConfig.safeDefaults()
                : circuitBreakerConfig;
        this.dlqFactory = dlqFactory;
        this.metrics = metrics;
        this.clock = clock;
        this.maxInFlight = maxInFlight;
        this.closeTimeoutMs = closeTimeoutMs;
        this.completionFailurePolicy = completionFailurePolicy == null ? CompletionFailurePolicy.FAIL_FAST : completionFailurePolicy;
        this.dlqFailurePolicy = dlqFailurePolicy == null ? DeadLetterQueueFailurePolicy.IGNORE : dlqFailurePolicy;
        this.eventSink = eventSink == null ? new SystemErrFeedEventSink() : eventSink;
        this.errorReporter = errorReporter == null ? new SystemErrErrorReporter() : errorReporter;
        this.maxBatchSize = maxBatchSize;
        this.batchMaxWaitMs = batchMaxWaitMs;
    }

    @Override
    public Feeder create() throws ConfigurationException {
        validate();
        return new QueueingFeeder(
                new ArrayBlockingQueue<>(queueCapacity),
                sinkFactory.create(),
                classifier,
                retryPolicy,
                dlqFactory.create(),
                metrics,
                clock,
                maxInFlight,
                closeTimeoutMs,
                completionFailurePolicy,
                dlqFailurePolicy,
                eventSink,
                completionRetryPolicy,
                circuitBreakerConfig,
                maxBatchSize,
                batchMaxWaitMs,
                null,
                errorReporter
        );
    }

    private void validate() throws ConfigurationException {
        if (queueCapacity <= 0) {
            throw new ConfigurationException("queueCapacity must be > 0");
        }
        if (sinkFactory == null) {
            throw new ConfigurationException("sinkFactory must not be null");
        }
        if (classifier == null) {
            throw new ConfigurationException("classifier must not be null");
        }
        if (retryPolicy == null) {
            throw new ConfigurationException("retryPolicy must not be null");
        }
        if (retryPolicy.maxRetries() < 0) {
            throw new ConfigurationException("retryPolicy maxRetries must be >= 0");
        }
        if (retryPolicy.maxRetries() > 0) {
            long firstBackoff = retryPolicy.backoffMillis(0);
            if (firstBackoff < 0) {
                throw new ConfigurationException("retryPolicy backoff must be >= 0");
            }
            long lastBackoff = retryPolicy.backoffMillis(Math.max(0, retryPolicy.maxRetries() - 1));
            if (lastBackoff < 0) {
                throw new ConfigurationException("retryPolicy backoff must be >= 0");
            }
        }
        if (completionRetryPolicy != null) {
            if (completionRetryPolicy.maxRetries() < 0) {
                throw new ConfigurationException("completionRetryPolicy maxRetries must be >= 0");
            }
            if (completionRetryPolicy.maxRetries() > 0) {
                long firstBackoff = completionRetryPolicy.backoffMillis(0);
                if (firstBackoff < 0) {
                    throw new ConfigurationException("completionRetryPolicy backoff must be >= 0");
                }
                long lastBackoff = completionRetryPolicy.backoffMillis(Math.max(0, completionRetryPolicy.maxRetries() - 1));
                if (lastBackoff < 0) {
                    throw new ConfigurationException("completionRetryPolicy backoff must be >= 0");
                }
            }
        }
        if (circuitBreakerConfig == null) {
            throw new ConfigurationException("circuitBreakerConfig must not be null");
        }
        if (circuitBreakerConfig.failureThreshold() < 0) {
            throw new ConfigurationException("circuitBreaker failureThreshold must be >= 0");
        }
        if (circuitBreakerConfig.openDurationMs() < 0) {
            throw new ConfigurationException("circuitBreaker openDurationMs must be >= 0");
        }
        if ((circuitBreakerConfig.failureThreshold() == 0) ^ (circuitBreakerConfig.openDurationMs() == 0)) {
            throw new ConfigurationException("circuitBreaker failureThreshold and openDurationMs must both be set or both be 0");
        }
        if (dlqFactory == null) {
            throw new ConfigurationException("dlqFactory must not be null");
        }
        if (metrics == null) {
            throw new ConfigurationException("metrics must not be null");
        }
        if (clock == null) {
            throw new ConfigurationException("clock must not be null");
        }
        if (maxInFlight < 0) {
            throw new ConfigurationException("maxInFlight must be >= 0");
        }
        if (closeTimeoutMs < 0) {
            throw new ConfigurationException("closeTimeoutMs must be >= 0");
        }
        if (maxBatchSize < 1) {
            throw new ConfigurationException("maxBatchSize must be >= 1");
        }
        if (batchMaxWaitMs < 0) {
            throw new ConfigurationException("batchMaxWaitMs must be >= 0");
        }
        if (maxInFlight > 0 && maxBatchSize > maxInFlight) {
            throw new ConfigurationException("maxBatchSize must be <= maxInFlight");
        }
        if (maxBatchSize > queueCapacity) {
            throw new ConfigurationException("maxBatchSize must be <= queueCapacity");
        }
    }
}
