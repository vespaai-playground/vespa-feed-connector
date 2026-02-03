package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.*;
import ai.vespa.example.feed.core.errors.*;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.LockSupport;
import java.io.OutputStream;
import java.io.PrintStream;
import org.junit.jupiter.api.BeforeAll;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;

class QueueingFeederTest {
    private static PrintStream originalErr;

    @BeforeAll
    static void suppressErr() {
        originalErr = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream()));
    }

    @Test
    void retriesOnRetryableSubmitFailure() throws Exception {
        // First attempt fails; second succeeds after retry.
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) throw new RetryableFeedException("try again");
            return CompletableFuture.completedFuture(null);
        });
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(0);
        Metrics metrics = Mockito.mock(Metrics.class);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                dlq,
                metrics,
                new TestClock()
        );

        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::1", "{}");
        feeder.enqueue(op);

        assertDoesNotThrow(feeder::close);
        assertEquals(2, sink.calls.get());
        assertTrue(dlq.entries.isEmpty());
        Mockito.verify(metrics, atLeastOnce()).gauge(eq("queue.size"), anyLong());
    }

    @Test
    void nonRetryableSubmitFailureGoesToDlqAndFailsClose() throws Exception {
        // Non-retryable submit-time failures should DLQ the op and surface on close().
        CountingSink sink = new CountingSink((op, attempt) -> {
            throw new NonRetryableFeedException("bad op");
        });
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::2", "{}");
        feeder.enqueue(op);

        assertTrue(waitForEntries(dlq, 1, 3000));
        assertEquals(1, dlq.entries.size());
        FeedException error = assertThrows(FeedException.class, feeder::close);
        assertTrue(error instanceof NonRetryableFeedException);
        assertTrue(dlq.entries.get(0).reason.contains("submit_failed"));
    }

    @Test
    void asyncFailureMarksFatalAndWritesDlq() throws Exception {
        // Async exceptions are treated as fatal and sent to DLQ by default.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new RuntimeException("boom"))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::3", "{}"));

        FeedException error = assertThrows(FeedException.class, feeder::close);
        assertTrue(error instanceof RetryableFeedException);
        assertTrue(error.getMessage().contains("Async submit failed"));

        assertTrue(dlq.awaitEntries(1000));
        assertEquals(1, dlq.entries.size());
        assertTrue(dlq.entries.get(0).reason.contains("completion_submit_failed"));
    }

    @Test
    void asyncFailureCanContinueWhenConfigured() throws Exception {
        // With DLQ_AND_CONTINUE, async failure should not make close() fail.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new RuntimeException("boom"))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock(),
                0,
                0,
                CompletionFailurePolicy.DLQ_AND_CONTINUE,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::9", "{}"));
        assertDoesNotThrow(feeder::close);

        assertTrue(dlq.awaitEntries(1000));
        assertEquals(1, dlq.entries.size());
    }

    @Test
    void drainsAfterFatalToDlq() throws Exception {
        // After a fatal async failure, remaining queued ops are drained to DLQ.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new RuntimeException("boom"))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(2);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(8),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::4", "{}"));
        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::5", "{}"));

        assertThrows(FeedException.class, feeder::close);

        assertTrue(dlq.awaitEntries(2000));
        assertEquals(2, dlq.entries.size());
        assertEquals(1, sink.calls.get());
        assertTrue(dlq.entries.stream().anyMatch(e -> e.reason.contains("completion_submit_failed")));
        assertTrue(dlq.entries.stream().anyMatch(e -> e.reason.contains("drained_after_fatal")));
    }

    @Test
    void conditionNotMetLogOnlyContinues() throws Exception {
        // ConditionNotMet LOG_ONLY should not fail or write to DLQ.
        CountingSink sink = new CountingSink((op, attempt) -> {
            throw new ConditionNotMetFeedException("condition not met", ConditionNotMetFeedException.Action.LOG_ONLY);
        });
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(0);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::c1", "{}"));
        assertDoesNotThrow(feeder::close);
        assertTrue(dlq.entries.isEmpty());
    }

    @Test
    void conditionNotMetDlqContinues() throws Exception {
        // ConditionNotMet DLQ_AND_CONTINUE should write to DLQ but keep feeding.
        CountingSink sink = new CountingSink((op, attempt) -> {
            throw new ConditionNotMetFeedException("condition not met", ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE);
        });
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::c2", "{}"));
        assertDoesNotThrow(feeder::close);
        assertTrue(dlq.awaitEntries(1000));
        assertEquals(1, dlq.entries.size());
        assertTrue(dlq.entries.get(0).reason.contains("condition_not_met"));
    }

    @Test
    void emitsEventsOnRetryAndFailure() throws Exception {
        // Retry and failure should emit events to the sink for observability.
        RecordingEventSink eventSink = new RecordingEventSink();
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) throw new RetryableFeedException("try again");
            throw new NonRetryableFeedException("fail");
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new TestClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                eventSink
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::evt", "{}"));
        assertThrows(FeedException.class, feeder::close);

        assertTrue(eventSink.events.stream().anyMatch(e -> "submit_failed".equals(e.type())));
    }

    @Test
    void eventSinkFailureDoesNotCrashFeeder() throws Exception {
        // Event sink errors should be swallowed so the feeder can keep running.
        FeedEventSink throwingSink = event -> {
            throw new RuntimeException("boom");
        };
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) throw new RetryableFeedException("try again");
            return CompletableFuture.completedFuture(null);
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new TestClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                throwingSink
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::evt2", "{}"));
        assertDoesNotThrow(feeder::close);
        assertEquals(2, sink.calls.get());
    }

    @Test
    void closeTimesOutWhenInflightNeverCompletes() throws Exception {
        // If async work never completes, close() should time out and surface a failure.
        CompletableFuture<Void> never = new CompletableFuture<>();
        CountingSink sink = new CountingSink((op, attempt) -> never);
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(0);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new AdvancingClock(),
                0,
                200,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::6", "{}"));

        FeedException error = assertThrows(FeedException.class, feeder::close);
        String message = error.getMessage();
        assertTrue(message.contains("Timed out waiting for in-flight operations")
                || message.contains("Timed out waiting for feeder worker"));
    }

    @Test
    void closeTimesOutWhenWorkerIsStuck() throws Exception {
        // If submit blocks forever, worker join should time out and close() fails.
        CountDownLatch entered = new CountDownLatch(1);
        CountingSink sink = new CountingSink((op, attempt) -> {
            entered.countDown();
            while (true) {
                LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(1));
            }
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                0,
                200,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::stuck", "{}"));
        assertTrue(entered.await(1000, TimeUnit.MILLISECONDS));

        FeedException error = assertThrows(FeedException.class, feeder::close);
        String message = error.getMessage();
        assertTrue(message.contains("Timed out waiting for feeder worker")
                || message.contains("Timed out waiting for in-flight operations"));
    }

    @Test
    void limitsMaxInFlight() throws Exception {
        // maxInFlight should block further submits until permits are released.
        CompletableFuture<Void> first = new CompletableFuture<>();
        CountDownLatch firstSubmitted = new CountDownLatch(1);
        CountDownLatch secondSubmitted = new CountDownLatch(1);

        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) {
                firstSubmitted.countDown();
                return first;
            }
            secondSubmitted.countDown();
            return CompletableFuture.completedFuture(null);
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                1,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::7", "{}"));
        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::8", "{}"));

        assertTrue(firstSubmitted.await(1000, TimeUnit.MILLISECONDS));
        assertFalse(secondSubmitted.await(200, TimeUnit.MILLISECONDS));

        first.complete(null);
        assertTrue(secondSubmitted.await(1000, TimeUnit.MILLISECONDS));
        assertDoesNotThrow(feeder::close);
    }

    @Test
    void batchesWhenSinkSupportsBatching() throws Exception {
        // When batching is enabled and supported, a batch submit is used.
        BlockingQueue<FeedOperation> queue = new ArrayBlockingQueue<>(8);
        queue.add(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::b1", "{}"));
        queue.add(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::b2", "{}"));
        queue.add(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::b3", "{}"));

        RecordingBatchSink sink = new RecordingBatchSink();

        QueueingFeeder feeder = new QueueingFeeder(
                queue,
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                3,
                0
        );

        assertDoesNotThrow(feeder::close);
        assertEquals(1, sink.batchCalls.get());
        assertEquals(3, sink.lastBatchSize.get());
    }

    @Test
    void batchFailureWritesAllToDlq() throws Exception {
        // A batch failure should DLQ every op in the batch.
        BlockingQueue<FeedOperation> queue = new ArrayBlockingQueue<>(8);
        queue.add(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::bf1", "{}"));
        queue.add(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::bf2", "{}"));

        RecordingBatchSink sink = new RecordingBatchSink(true);
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(2);

        QueueingFeeder feeder = new QueueingFeeder(
                queue,
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                10,
                0
        );

        assertThrows(FeedException.class, feeder::close);
        assertTrue(dlq.awaitEntries(1000));
        assertEquals(2, dlq.entries.size());
    }

    @Test
    void asyncConditionNotMetLogOnlyDoesNotFail() throws Exception {
        // Async conditionNotMet LOG_ONLY should log but not fail or DLQ.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new ConditionNotMetFeedException(
                        "condition not met", ConditionNotMetFeedException.Action.LOG_ONLY))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(0);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::ac1", "{}"));
        assertDoesNotThrow(feeder::close);
        assertTrue(dlq.entries.isEmpty());
    }

    @Test
    void asyncConditionNotMetDlqContinues() throws Exception {
        // Async conditionNotMet DLQ_AND_CONTINUE should DLQ but not fail close().
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new ConditionNotMetFeedException(
                        "condition not met", ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::ac2", "{}"));
        assertDoesNotThrow(feeder::close);
        assertTrue(dlq.awaitEntries(1000));
        assertEquals(1, dlq.entries.size());
        assertTrue(dlq.entries.get(0).reason.contains("condition_not_met"));
    }

    @Test
    void dlqFailurePolicyFailFastSurfacesDlqError() throws Exception {
        // When DLQ fails and policy is FAIL_FAST, the feeder should surface a fatal error.
        CountingSink sink = new CountingSink((op, attempt) -> {
            throw new NonRetryableFeedException("bad op");
        });
        ThrowingDeadLetterQueue dlq = new ThrowingDeadLetterQueue();

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.FAIL_FAST,
                new NoopFeedEventSink()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::dlq1", "{}"));
        FeedException error = assertThrows(FeedException.class, feeder::close);
        assertTrue(error.getMessage().contains("DLQ write failed"));
    }

    @Test
    void enqueueAfterFatalThrowsImmediately() throws Exception {
        // Once a fatal error is set, enqueue should throw even if the queue accepts the op.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new RuntimeException("boom"))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new TestClock()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::fatal", "{}"));
        assertTrue(dlq.awaitEntries(1000));

        FeedException error = assertThrows(FeedException.class,
                () -> feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::later", "{}")));
        assertTrue(error.getMessage().contains("Async submit failed"));
    }

    @Test
    void runtimeExceptionRetryEmitsRetryEvent() throws Exception {
        // Runtime exceptions during submit should emit retry events just like FeedException retries.
        RecordingEventSink eventSink = new RecordingEventSink();
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) throw new RuntimeException("boom");
            return CompletableFuture.completedFuture(null);
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(1, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new TestClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                eventSink
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::rt1", "{}"));
        assertDoesNotThrow(feeder::close);

        assertTrue(eventSink.events.stream().anyMatch(e -> "retrying_submit".equals(e.type())));
    }

    @Test
    void asyncRetryHappensWhenConfigured() throws Exception {
        // Async failures should retry when completionRetryPolicy is configured.
        CountDownLatch secondAttempt = new CountDownLatch(1);
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) {
                return CompletableFuture.failedFuture(new RetryableFeedException("try again"));
            }
            secondAttempt.countDown();
            return CompletableFuture.completedFuture(null);
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                new DefaultRetryPolicy(1, 0, 0),
                CircuitBreakerConfig.disabled(),
                1,
                0
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::ar1", "{}"));
        assertTrue(secondAttempt.await(1000, TimeUnit.MILLISECONDS));
        assertDoesNotThrow(feeder::close);
        assertEquals(2, sink.calls.get());
    }

    @Test
    void asyncRetryStopsWhenNonRetryableFailureOccurs() throws Exception {
        // Async retries should stop when a non-retryable failure occurs.
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) {
                return CompletableFuture.failedFuture(new RetryableFeedException("try again"));
            }
            return CompletableFuture.failedFuture(new NonRetryableFeedException("bad op"));
        });
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                new DefaultRetryPolicy(2, 0, 0),
                CircuitBreakerConfig.disabled(),
                1,
                0
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::ar-stop", "{}"));
        assertTrue(dlq.awaitEntries(1000));
        assertEquals(1, dlq.entries.size());
        FeedException error = assertThrows(FeedException.class, feeder::close);
        assertTrue(error instanceof NonRetryableFeedException);
    }

    @Test
    void asyncRetrySchedulerRejectionFallsBackToDlq() throws Exception {
        // If async retry scheduling fails, the op should be DLQ'd and surfaced.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new RetryableFeedException("boom"))
        );
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);
        ScheduledExecutorService rejectingScheduler = new RejectingScheduledExecutorService();

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                new DefaultRetryPolicy(1, 0, 0),
                CircuitBreakerConfig.disabled(),
                1,
                0,
                rejectingScheduler,
                null
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::ar-reject", "{}"));
        assertTrue(dlq.awaitEntries(1000));
        assertEquals(1, dlq.entries.size());
        assertThrows(FeedException.class, feeder::close);
    }

    @Test
    void circuitBreakerOpensAndClosesOnRetryableFailures() throws Exception {
        // Circuit breaker should open on consecutive retryable failures and close after success.
        AdvancingClock clock = new AdvancingClock();
        RecordingEventSink eventSink = new RecordingEventSink();
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt < 2) {
                throw new RetryableFeedException("try again");
            }
            return CompletableFuture.completedFuture(null);
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(2, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                clock,
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                eventSink,
                null,
                new CircuitBreakerConfig(2, 50),
                1,
                0
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::cb1", "{}"));
        assertDoesNotThrow(feeder::close);

        assertTrue(eventSink.events.stream().anyMatch(e -> "circuit_open".equals(e.type())));
        assertTrue(eventSink.events.stream().anyMatch(e -> "circuit_closed".equals(e.type())));
        // Shutdown bypasses circuit wait to drain promptly, so no timing assertion here.
    }

    @Test
    void asyncRetrySubmitTimeConditionNotMetLogOnlyDoesNotDlq() throws Exception {
        // If async attempt throws ConditionNotMet at submit-time, it should log and continue.
        CountingSink sink = new CountingSink((op, attempt) -> {
            throw new ConditionNotMetFeedException("not met", ConditionNotMetFeedException.Action.LOG_ONLY);
        });
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(0);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                CircuitBreakerConfig.disabled(),
                1,
                0
        );

        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::ar-cnm", "{}");
        invokeSubmitAsyncAttempt(feeder, java.util.List.of(op), 1);
        assertDoesNotThrow(feeder::close);
        assertEquals(0, dlq.entries.size());
    }

    @Test
    void batchWaitsForMaxAndSubmitsSingleItemWhenNoMoreArrive() throws Exception {
        // When batchMaxWaitMs > 0 and no extra ops arrive, only the first op is submitted.
        BlockingQueue<FeedOperation> queue = new ArrayBlockingQueue<>(4);
        queue.add(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::bw1", "{}"));

        RecordingBatchSink sink = new RecordingBatchSink();

        QueueingFeeder feeder = new QueueingFeeder(
                queue,
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                CircuitBreakerConfig.disabled(),
                3,
                1
        );

        assertDoesNotThrow(feeder::close);
        assertEquals(0, sink.batchCalls.get());
        assertEquals(1, sink.submitCalls.get());
    }

    @Test
    void awaitCircuitClosedWaitsUntilOpenDurationExpires() throws Exception {
        // When circuit is open, enqueue should wait until it closes.
        AdvancingClock clock = new AdvancingClock();
        CountingSink sink = new CountingSink((op, attempt) -> {
            if (attempt == 0) {
                throw new RetryableFeedException("boom");
            }
            return CompletableFuture.completedFuture(null);
        });

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                clock,
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                null,
                new CircuitBreakerConfig(1, 200),
                1,
                0
        );

        Object breaker = getField(feeder, "circuitBreaker");
        java.lang.reflect.Method recordFailure = breaker.getClass().getDeclaredMethod("recordFailure", long.class);
        recordFailure.setAccessible(true);
        recordFailure.invoke(breaker, clock.nowMillis());

        invokeAwaitCircuitClosed(feeder, java.util.List.of(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::cb-open", "{}")));
        assertTrue(clock.nowMillis() >= 200);
    }

    @Test
    void completionFailurePolicyDlqContinueDoesNotSetFatal() throws Exception {
        // Async failures with DLQ_AND_CONTINUE should not mark feeder fatal.
        CountingSink sink = new CountingSink((op, attempt) ->
                CompletableFuture.failedFuture(new RetryableFeedException("boom")));
        RecordingDeadLetterQueue dlq = new RecordingDeadLetterQueue(1);

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(4),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                dlq,
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.DLQ_AND_CONTINUE,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink()
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::async-continue", "{}"));
        assertDoesNotThrow(feeder::close);
        assertTrue(dlq.awaitEntries(1000));
    }

    @Test
    void shutsDownOwnedAsyncRetrySchedulerOnClose() throws Exception {
        // When async retry is enabled with default scheduler, close() should shut it down.
        CountingSink sink = new CountingSink((op, attempt) -> CompletableFuture.completedFuture(null));

        QueueingFeeder feeder = new QueueingFeeder(
                new ArrayBlockingQueue<>(2),
                sink,
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(0, 0, 0),
                new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock(),
                0,
                0,
                CompletionFailurePolicy.FAIL_FAST,
                DeadLetterQueueFailurePolicy.IGNORE,
                new NoopFeedEventSink(),
                new DefaultRetryPolicy(1, 0, 0),
                CircuitBreakerConfig.disabled(),
                1,
                0
        );

        feeder.enqueue(new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::sched", "{}"));
        feeder.close();

        ScheduledExecutorService scheduler = (ScheduledExecutorService) getField(feeder, "asyncRetryScheduler");
        assertNotNull(scheduler);
        assertTrue(scheduler.isShutdown());
    }

    private interface SinkBehavior {
        CompletableFuture<Void> apply(FeedOperation op, int attempt) throws FeedException;
    }

    private static final class CountingSink implements OperationSink {
        private final AtomicInteger calls = new AtomicInteger(0);
        private final SinkBehavior behavior;

        private CountingSink(SinkBehavior behavior) {
            this.behavior = behavior;
        }

        @Override
        public CompletableFuture<Void> submit(FeedOperation op) throws FeedException {
            int attempt = calls.getAndIncrement();
            return behavior.apply(op, attempt);
        }

        @Override
        public void close() {
        }
    }

    private static final class RecordingBatchSink implements BatchOperationSink {
        private final AtomicInteger batchCalls = new AtomicInteger(0);
        private final AtomicInteger submitCalls = new AtomicInteger(0);
        private final AtomicInteger lastBatchSize = new AtomicInteger(0);
        private final boolean fail;

        private RecordingBatchSink() {
            this(false);
        }

        private RecordingBatchSink(boolean fail) {
            this.fail = fail;
        }

        @Override
        public CompletableFuture<Void> submitBatch(java.util.List<FeedOperation> ops) {
            batchCalls.incrementAndGet();
            lastBatchSize.set(ops.size());
            if (fail) {
                return CompletableFuture.failedFuture(new RuntimeException("batch boom"));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> submit(FeedOperation op) {
            submitCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
        }
    }

    private static final class RecordingDeadLetterQueue implements DeadLetterQueue {
        private final List<Entry> entries = new CopyOnWriteArrayList<>();
        private final CountDownLatch latch;

        private RecordingDeadLetterQueue(int expected) {
            this.latch = new CountDownLatch(expected);
        }

        @Override
        public void write(FeedOperation op, String reason, Throwable error) {
            entries.add(new Entry(op, reason, error));
            latch.countDown();
        }

        @Override
        public void close() {
        }

        private boolean awaitEntries(long timeoutMs) throws InterruptedException {
            return latch.await(timeoutMs, TimeUnit.MILLISECONDS);
        }
    }

    private static final class ThrowingDeadLetterQueue implements DeadLetterQueue {
        @Override
        public void write(FeedOperation op, String reason, Throwable error) {
            throw new RuntimeException("dlq down");
        }

        @Override
        public void close() {
        }
    }

    private record Entry(FeedOperation op, String reason, Throwable error) {}

    private static final class TestClock implements Clock {
        @Override
        public long nowMillis() {
            return 0;
        }

        @Override
        public void sleepMillis(long ms) {
        }
    }

    private static final class RecordingEventSink implements FeedEventSink {
        private final java.util.List<FeedEvent> events = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        public void emit(FeedEvent event) {
            events.add(event);
        }
    }

    private static final class RejectingScheduledExecutorService extends AbstractExecutorService
            implements ScheduledExecutorService {
        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return true;
        }

        @Override
        public boolean isTerminated() {
            return true;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }

        @Override
        public void execute(Runnable command) {
            throw new RejectedExecutionException("rejecting");
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            throw new RejectedExecutionException("rejecting");
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            throw new RejectedExecutionException("rejecting");
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
            throw new RejectedExecutionException("rejecting");
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
            throw new RejectedExecutionException("rejecting");
        }
    }

    private static final class InlineScheduledExecutorService extends AbstractExecutorService
            implements ScheduledExecutorService {
        private volatile boolean shutdown = false;

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public java.util.List<Runnable> shutdownNow() {
            shutdown = true;
            return java.util.List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return shutdown;
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            command.run();
            return new CompletedScheduledFuture();
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            try {
                return new CompletedScheduledFuture<>(callable.call());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
            command.run();
            return new CompletedScheduledFuture();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
            command.run();
            return new CompletedScheduledFuture();
        }
    }

    private static final class CompletedScheduledFuture<V> implements ScheduledFuture<V> {
        private final V value;

        private CompletedScheduledFuture() {
            this(null);
        }

        private CompletedScheduledFuture(V value) {
            this.value = value;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return 0;
        }

        @Override
        public int compareTo(Delayed o) {
            return 0;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public boolean isDone() {
            return true;
        }

        @Override
        public V get() {
            return value;
        }

        @Override
        public V get(long timeout, TimeUnit unit) {
            return value;
        }
    }

    private static boolean waitForEntries(RecordingDeadLetterQueue dlq, int expected, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (dlq.entries.size() >= expected) {
                return true;
            }
            Thread.sleep(25);
        }
        return dlq.entries.size() >= expected;
    }

    private static final class AdvancingClock implements Clock {
        private final AtomicLong now = new AtomicLong(0);

        @Override
        public long nowMillis() {
            return now.get();
        }

        @Override
        public void sleepMillis(long ms) {
            now.addAndGet(ms);
        }
    }

    private static Object getField(Object target, String name) throws Exception {
        java.lang.reflect.Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        java.lang.reflect.Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static void invokeSubmitAsyncAttempt(QueueingFeeder feeder, java.util.List<FeedOperation> ops,
                                                 int attemptNumber) throws Exception {
        java.lang.reflect.Method method = QueueingFeeder.class.getDeclaredMethod(
                "submitAsyncAttempt", java.util.List.class, int.class);
        method.setAccessible(true);
        method.invoke(feeder, ops, attemptNumber);
    }

    private static void invokeAwaitCircuitClosed(QueueingFeeder feeder, java.util.List<FeedOperation> ops)
            throws Exception {
        java.lang.reflect.Method method = QueueingFeeder.class.getDeclaredMethod(
                "awaitCircuitClosed", java.util.List.class);
        method.setAccessible(true);
        method.invoke(feeder, ops);
    }
}
