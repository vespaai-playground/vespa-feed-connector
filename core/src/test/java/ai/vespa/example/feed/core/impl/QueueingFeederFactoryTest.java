package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.*;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import java.io.OutputStream;
import java.io.PrintStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeAll;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QueueingFeederFactoryTest {
    private static PrintStream originalErr;

    @BeforeAll
    static void suppressErr() {
        originalErr = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream()));
    }

    @Test
    void createsFeederWithPerInstanceDlq() throws Exception {
        AtomicInteger sinkCreates = new AtomicInteger();
        AtomicInteger dlqCreates = new AtomicInteger();

        OperationSinkFactory sinkFactory = () -> {
            sinkCreates.incrementAndGet();
            return new OperationSink() {
                @Override
                public CompletableFuture<Void> submit(FeedOperation op) {
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public void close() {
                }
            };
        };

        DeadLetterQueueFactory dlqFactory = () -> {
            dlqCreates.incrementAndGet();
            return new NoopDeadLetterQueue();
        };

        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                sinkFactory,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlqFactory,
                new NoopMetrics(),
                new SystemClock()
        );

        Feeder feeder = factory.create();
        assertNotNull(feeder);
        feeder.close();

        assertEquals(1, sinkCreates.get());
        assertEquals(1, dlqCreates.get());
    }

    @Test
    void rejectsInvalidConfiguration() {
        QueueingFeederFactory factory = new QueueingFeederFactory(
                0,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock()
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsInvalidBatchConfiguration() {
        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                0,
                -1
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsInvalidRetryPolicy() {
        RetryPolicy badPolicy = new RetryPolicy() {
            @Override public int maxRetries() { return -1; }
            @Override public long backoffMillis(int attempt) { return 0; }
        };

        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                badPolicy,
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock()
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsNegativeBackoffInRetryPolicy() {
        RetryPolicy badPolicy = new RetryPolicy() {
            @Override public int maxRetries() { return 2; }
            @Override public long backoffMillis(int attempt) { return -1; }
        };

        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                badPolicy,
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock()
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsInvalidAsyncRetryPolicy() {
        RetryPolicy badAsync = new RetryPolicy() {
            @Override public int maxRetries() { return -1; }
            @Override public long backoffMillis(int attempt) { return 0; }
        };

        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                badAsync,
                CircuitBreakerConfig.safeDefaults(),
                1,
                0
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsAsyncRetryNegativeBackoff() {
        RetryPolicy badAsync = new RetryPolicy() {
            @Override public int maxRetries() { return 1; }
            @Override public long backoffMillis(int attempt) { return -5; }
        };

        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                badAsync,
                CircuitBreakerConfig.safeDefaults(),
                1,
                0
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsCircuitBreakerMismatch() {
        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                new CircuitBreakerConfig(0, 5000),
                1,
                0
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsCircuitBreakerNegativeValues() {
        QueueingFeederFactory factory = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                new CircuitBreakerConfig(-1, -5),
                1,
                0
        );

        assertThrows(ConfigurationException.class, factory::create);
    }

    @Test
    void rejectsBatchSizeLargerThanQueueOrInflight() {
        QueueingFeederFactory tooLargeForQueue = new QueueingFeederFactory(
                2,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                CircuitBreakerConfig.safeDefaults(),
                3,
                0
        );
        assertThrows(ConfigurationException.class, tooLargeForQueue::create);

        QueueingFeederFactory tooLargeForInflight = new QueueingFeederFactory(
                10,
                () -> new NoopOperationSink(),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                NoopDeadLetterQueue::new,
                new NoopMetrics(),
                new SystemClock(),
                2,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                CircuitBreakerConfig.safeDefaults(),
                3,
                0
        );
        assertThrows(ConfigurationException.class, tooLargeForInflight::create);
    }

    private static final class NoopOperationSink implements OperationSink {
        @Override
        public CompletableFuture<Void> submit(FeedOperation op) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
        }
    }
}
