package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.*;
import ai.vespa.example.feed.core.errors.FeedException;
import ai.vespa.example.feed.core.errors.NonRetryableFeedException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class QueueingFeederStressIT {

    @Test
    void shutdownDrainCompletesUnderSustainedLoad() {
        int producers = 8;
        int durationMs = 1500;
        AtomicInteger submitted = new AtomicInteger(0);
        AtomicInteger completed = new AtomicInteger(0);

        OperationSink sink = new OperationSink() {
            @Override
            public CompletableFuture<Void> submit(FeedOperation op) {
                int count = completed.incrementAndGet();
                return CompletableFuture.runAsync(() -> {
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException ignored) {
                    }
                });
            }

            @Override
            public void close() {
            }
        };

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(1000),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                128,
                3000,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                CircuitBreakerConfig.disabled(),
                1,
                0
        );

        ExecutorService pool = Executors.newFixedThreadPool(producers);
        long deadline = System.currentTimeMillis() + durationMs;
        for (int i = 0; i < producers; i++) {
            pool.submit(() -> {
                while (System.currentTimeMillis() < deadline) {
                    try {
                        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT,
                                "id:ns:doc::" + ThreadLocalRandom.current().nextInt(), "{}"));
                        submitted.incrementAndGet();
                    } catch (FeedException | InterruptedException ignored) {
                        break;
                    }
                }
            });
        }

        pool.shutdown();
        try {
            pool.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
        }

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            try {
                feeder.close();
            } catch (FeedException e) {
                throw new RuntimeException(e);
            }
        });
    }

    @Test
    void dlqPressureDoesNotHangWithSlowWrites() throws Exception {
        int ops = 200;
        SlowDeadLetterQueue dlq = new SlowDeadLetterQueue(5);
        OperationSink sink = new OperationSink() {
            @Override
            public CompletableFuture<Void> submit(FeedOperation op) {
                return CompletableFuture.failedFuture(new NonRetryableFeedException("fail"));
            }

            @Override
            public void close() {
            }
        };

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(ops),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new SystemClock(),
                64,
                5000,
                CompletionFailurePolicy.DLQ_AND_CONTINUE,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                CircuitBreakerConfig.disabled(),
                1,
                0
        );

        for (int i = 0; i < ops; i++) {
            feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::" + i, "{}"));
        }

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            try {
                feeder.close();
            } catch (FeedException e) {
                throw new RuntimeException(e);
            }
        });

        assertEquals(ops, dlq.count());
    }

    private static final class SlowDeadLetterQueue implements DeadLetterQueue {
        private final int delayMs;
        private final List<Entry> entries = new ArrayList<>();

        private SlowDeadLetterQueue(int delayMs) {
            this.delayMs = delayMs;
        }

        @Override
        public synchronized void write(FeedOperation op, String reason, Throwable error) {
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException ignored) {
            }
            entries.add(new Entry(op, reason));
        }

        @Override
        public void close() {
        }

        private synchronized int count() {
            return entries.size();
        }
    }

    private record Entry(FeedOperation op, String reason) {}
}
