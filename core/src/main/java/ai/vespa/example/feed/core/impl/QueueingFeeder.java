package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.*;
import ai.vespa.example.feed.core.errors.*;

import java.util.Map;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Producer-consumer feeder (single worker thread + async sink):
 * - enqueue(op) pushes work into a bounded queue to apply backpressure.
 * - worker thread drains the queue, optionally batches, and submits to the sink asynchronously.
 * - async completion handles success, retries, DLQ writes, and fatal failure propagation.
 * - close() triggers drain, enforces timeouts, and waits for in-flight operations to finish.
 */
public class QueueingFeeder implements Feeder {

    // Core wiring: queue of inbound ops, sink that submits them, and policies that classify failures.
    private final BlockingQueue<FeedOperation> queue;
    private final OperationSink sink;
    private final FailureClassifier classifier;
    private final RetryPolicy retryPolicy;
    private final RetryPolicy completionRetryPolicy;
    private final DeadLetterQueue dlq;
    private final Metrics metrics;
    private final Clock clock;
    // Optional safety guards.
    private final SimpleCircuitBreaker circuitBreaker;
    private final Semaphore inFlightLimiter;
    private final long closeTimeoutMs;
    private final CompletionFailurePolicy completionFailurePolicy;
    private final DeadLetterQueueFailurePolicy dlqFailurePolicy;
    // Observability and batching.
    private final FeedEventSink eventSink;
    private final ErrorReporter errorReporter;
    private final int maxBatchSize;
    private final long batchMaxWaitMs;
    // Async retry scheduling (only created if enabled and not supplied).
    private final ScheduledExecutorService asyncRetryScheduler;
    private final boolean ownsAsyncRetryScheduler;

    // Shutdown + worker state.
    private final AtomicBoolean draining = new AtomicBoolean(false);
    private final AtomicInteger inFlight = new AtomicInteger(0);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Thread worker;

    // First fatal error is sticky and becomes the user-visible failure reason.
    private final AtomicReference<FeedException> firstFatal = new AtomicReference<>();
    // Set when close() begins to enforce producer/worker deadlines.
    private volatile long closeDeadlineMs = 0;

    public QueueingFeeder(
            BlockingQueue<FeedOperation> queue,
            OperationSink sink,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueue dlq,
            Metrics metrics,
            Clock clock
    ) {
        this(queue, sink, classifier, retryPolicy, dlq, metrics, clock, 0, 0,
                CompletionFailurePolicy.FAIL_FAST, DeadLetterQueueFailurePolicy.IGNORE, new SystemErrFeedEventSink(),
                null, null, 1, 0, null, null);
    }

    public QueueingFeeder(
            BlockingQueue<FeedOperation> queue,
            OperationSink sink,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueue dlq,
            Metrics metrics,
            Clock clock,
            int maxInFlight,
            long closeTimeoutMs,
            CompletionFailurePolicy completionFailurePolicy,
            DeadLetterQueueFailurePolicy dlqFailurePolicy,
            FeedEventSink eventSink
    ) {
        this(queue, sink, classifier, retryPolicy, dlq, metrics, clock, maxInFlight, closeTimeoutMs,
                completionFailurePolicy, dlqFailurePolicy, eventSink, null, null, 1, 0, null, null);
    }

    public QueueingFeeder(
            BlockingQueue<FeedOperation> queue,
            OperationSink sink,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueue dlq,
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
        this(queue, sink, classifier, retryPolicy, dlq, metrics, clock, maxInFlight, closeTimeoutMs,
                completionFailurePolicy, dlqFailurePolicy, eventSink, completionRetryPolicy, circuitBreakerConfig,
                maxBatchSize, batchMaxWaitMs, null, null);
    }

    public QueueingFeeder(
            BlockingQueue<FeedOperation> queue,
            OperationSink sink,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueue dlq,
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
            ScheduledExecutorService asyncRetrySchedulerOverride,
            ErrorReporter errorReporter
    ) {
        this.queue = queue;
        this.sink = sink;
        this.classifier = classifier;
        this.retryPolicy = retryPolicy;
        this.completionRetryPolicy = completionRetryPolicy;
        this.dlq = dlq;
        this.metrics = metrics;
        this.clock = clock;
        // Default circuit breaker to safe defaults when not provided.
        CircuitBreakerConfig breakerConfig = circuitBreakerConfig == null
                ? CircuitBreakerConfig.safeDefaults()
                : circuitBreakerConfig;
        this.circuitBreaker = breakerConfig.enabled() ? new SimpleCircuitBreaker(breakerConfig) : null;
        // Normalize optional parameters and defaults.
        this.closeTimeoutMs = Math.max(0, closeTimeoutMs);
        this.inFlightLimiter = maxInFlight > 0 ? new Semaphore(maxInFlight) : null;
        this.completionFailurePolicy = completionFailurePolicy == null ? CompletionFailurePolicy.FAIL_FAST : completionFailurePolicy;
        this.dlqFailurePolicy = dlqFailurePolicy == null ? DeadLetterQueueFailurePolicy.IGNORE : dlqFailurePolicy;
        this.eventSink = eventSink == null ? new SystemErrFeedEventSink() : eventSink;
        this.errorReporter = errorReporter == null ? new SystemErrErrorReporter() : errorReporter;
        this.maxBatchSize = Math.max(1, maxBatchSize);
        this.batchMaxWaitMs = Math.max(0, batchMaxWaitMs);
        // Async retries use a dedicated scheduler unless one is supplied.
        if (completionRetryPolicy != null && completionRetryPolicy.maxRetries() > 0) {
            if (asyncRetrySchedulerOverride != null) {
                this.asyncRetryScheduler = asyncRetrySchedulerOverride;
                this.ownsAsyncRetryScheduler = false;
            } else {
                this.asyncRetryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "queueing-feeder-async-retry");
                    t.setDaemon(true);
                    return t;
                });
                this.ownsAsyncRetryScheduler = true;
            }
        } else {
            this.asyncRetryScheduler = null;
            this.ownsAsyncRetryScheduler = false;
        }

        // Dedicated worker thread drains queue and submits to the sink.
        this.worker = new Thread(this::loop, "queueing-feeder");
        this.worker.setDaemon(true);
        this.worker.start();
    }

    public QueueingFeeder(
            BlockingQueue<FeedOperation> queue,
            OperationSink sink,
            FailureClassifier classifier,
            RetryPolicy retryPolicy,
            DeadLetterQueue dlq,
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
        this(queue, sink, classifier, retryPolicy, dlq, metrics, clock, maxInFlight, closeTimeoutMs,
                completionFailurePolicy, dlqFailurePolicy, eventSink, null, null, maxBatchSize, batchMaxWaitMs, null, null);
    }

    @Override
    public void enqueue(FeedOperation op) throws FeedException, InterruptedException {
        // Fast-fail on closed or previously fatal feeder.
        if (closed.get()) throw new FeedException("Feeder already closed");
        FeedException fatal = firstFatal.get();
        if (fatal != null) throw fatal;
        while (true) {
            // Re-check on each wait cycle to avoid enqueuing after shutdown/fatal.
            if (closed.get()) throw new FeedException("Feeder already closed");
            fatal = firstFatal.get();
            if (fatal != null) throw fatal;
            // Bounded offer to provide backpressure but still allow periodic shutdown checks.
            if (queue.offer(op, 200, TimeUnit.MILLISECONDS)) {
                metrics.gauge("queue.size", queue.size());
                // Hard guarantee: if a fatal error was set concurrently, surface it even after enqueue.
                FeedException afterOfferFatal = firstFatal.get();
                if (afterOfferFatal != null) {
                    // Best-effort removal if the worker hasn't taken it yet.
                    queue.remove(op);
                    throw afterOfferFatal;
                }
                if (closed.get()) {
                    // If closed raced with enqueue, remove and surface closure to caller.
                    queue.remove(op);
                    throw new FeedException("Feeder already closed");
                }
                return;
            }
            // If close() is timing out, stop blocking producers.
            if (closeDeadlineMs > 0 && clock.nowMillis() > closeDeadlineMs) {
                throw new RetryableFeedException("Timed out waiting to enqueue");
            }
        }
    }

    @Override
    public void close() throws FeedException {
        // Idempotent close; only first caller performs shutdown.
        if (!closed.compareAndSet(false, true)) return;
        // Signal the worker to drain the queue then stop.
        draining.set(true);
        if (closeTimeoutMs > 0) {
            closeDeadlineMs = clock.nowMillis() + closeTimeoutMs;
        }

        try {
            if (closeTimeoutMs > 0) {
                // Wait for worker to finish; interrupt if it exceeds the deadline.
                worker.join(closeTimeoutMs);
                if (worker.isAlive()) {
                    setFatal(new NonRetryableFeedException("Timed out waiting for feeder worker to finish"));
                    worker.interrupt();
                    worker.join(closeTimeoutMs);
                }
            } else {
                worker.join();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FeedException("Interrupted while closing feeder", e);
        } finally {
            if (asyncRetryScheduler != null) {
                if (ownsAsyncRetryScheduler) {
                    asyncRetryScheduler.shutdownNow();
                }
            }
            if (!worker.isAlive()) {
                // Only close shared resources once the worker stops to avoid races.
                try { sink.close(); } catch (Exception ignored) {}
                try { dlq.close(); } catch (Exception ignored) {}
            }
        }

        FeedException fatal = firstFatal.get();
        if (fatal != null) throw fatal;
    }

    private void loop() {
        try {
            // Main worker loop: drain queue until close() requests draining and queue is empty.
            while (!draining.get() || !queue.isEmpty()) {
                FeedOperation op = queue.poll(200, TimeUnit.MILLISECONDS);
                if (op == null) continue;
                // If batching is enabled and the sink supports it, collect more ops.
                boolean canBatch = sink instanceof BatchOperationSink && maxBatchSize > 1;
                java.util.List<FeedOperation> batch = canBatch ? collectBatch(op) : java.util.List.of(op);

                FeedException fatal = firstFatal.get();
                if (fatal != null) {
                    // Drain remaining ops to DLQ after a fatal error to avoid silent drops.
                    metrics.add("feed.dlq", batch.size());
                    for (FeedOperation entry : batch) {
                        writeDlq(entry, "drained_after_fatal", fatal, 0, false);
                        emitEvent(FeedEvent.Level.WARN, "drained_after_fatal", entry, fatal.getMessage(), fatal,
                                eventAttrs(batch.size(), "reason", "fatal"));
                    }
                    continue;
                }

                // Normal path: submit with retry/backoff.
                submitWithRetry(batch);
            }

            // On shutdown, wait for all async submissions to complete (or timeout).
            while (inFlight.get() > 0) {
                if (closeDeadlineMs > 0 && clock.nowMillis() > closeDeadlineMs) {
                    setFatal(new NonRetryableFeedException("Timed out waiting for in-flight operations to finish"));
                    break;
                }
                clock.sleepMillis(50);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            setFatal(new RetryableFeedException("Feeder worker interrupted", e));
        } catch (FeedException e) {
            setFatal(e);
        }
    }

    private void submitWithRetry(FeedOperation op) throws FeedException {
        submitWithRetry(java.util.List.of(op));
    }

    private void submitWithRetry(java.util.List<FeedOperation> ops) throws FeedException {
        int attempts = 0;

        while (true) {
            // Circuit breaker may delay before allowing the next submission.
            awaitCircuitClosed(ops);
            FeedException fatal = firstFatal.get();
            if (fatal != null) {
                // If a fatal error was already recorded, do not submit; drain to DLQ.
                metrics.add("feed.dlq", ops.size());
                for (FeedOperation entry : ops) {
                    writeDlq(entry, "drained_after_fatal", fatal, 0, false);
                    emitEvent(FeedEvent.Level.WARN, "drained_after_fatal", entry, fatal.getMessage(), fatal,
                            eventAttrs(ops.size(), "reason", "fatal"));
                }
                return;
            }
            int permitsAcquired = 0;
            boolean inFlightIncremented = false;
            try {
                // Enforce optional in-flight cap before submitting to the sink.
                permitsAcquired = acquireInFlightPermits(ops.size());
                inFlight.addAndGet(ops.size());
                inFlightIncremented = true;
                int attemptNumber = attempts + 1;
                long startMs = clock.nowMillis();
                CompletableFuture<Void> f;
                if (ops.size() > 1 && sink instanceof BatchOperationSink batchSink) {
                    // Batch path: a single future represents the entire batch result.
                    f = batchSink.submitBatch(ops);
                } else {
                    f = sink.submit(ops.get(0));
                }
                final int permits = permitsAcquired;

                // Completion (success or failure) is handled asynchronously.
                f.whenComplete((ok, throwable) ->
                        handleAsyncCompletion(ops, attemptNumber, startMs, permits, throwable));

                // The async submission is in-flight; caller returns immediately.
                return; // submitted successfully (async)

            } catch (FeedException e) {
                if (inFlightIncremented) {
                    inFlight.addAndGet(-ops.size()); // submit threw before future
                }
                if (permitsAcquired > 0) {
                    releaseInFlightPermits(permitsAcquired);
                }
                if (e instanceof ConditionNotMetFeedException conditionNotMet) {
                    // Rare: condition-not-met surfaced at submit-time (not async completion).
                    // Most Vespa condition-not-met results arrive via async completion.
                    if (conditionNotMet.action() == ConditionNotMetFeedException.Action.LOG_ONLY) {
                        // ConditionNotMet at submit-time: log and continue.
                        for (FeedOperation entry : ops) {
                            emitEvent(FeedEvent.Level.WARN, "condition_not_met", entry,
                                    conditionNotMet.getMessage(), conditionNotMet,
                                    eventAttrs(ops.size(), "action", "LOG_ONLY"));
                        }
                        return;
                    }
                    if (conditionNotMet.action() == ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE) {
                        // ConditionNotMet at submit-time: DLQ and continue.
                        metrics.add("feed.dlq", ops.size());
                        for (FeedOperation entry : ops) {
                            writeDlq(entry, "condition_not_met", conditionNotMet, attempts + 1, false);
                            emitEvent(FeedEvent.Level.WARN, "condition_not_met", entry,
                                    conditionNotMet.getMessage(), conditionNotMet,
                                    eventAttrs(ops.size(), "action", "DLQ_AND_CONTINUE"));
                        }
                        return;
                    }
                }
                attempts++;

                recordCircuitFailureIfRetryable(ops, e);
                if (classifier.isRetryable(e) && attempts <= retryPolicy.maxRetries()) {
                    // Retryable submit-time failure: record and back off.
                    metrics.add("feed.retry", ops.size());
                    for (FeedOperation entry : ops) {
                        emitEvent(FeedEvent.Level.WARN, "retrying_submit", entry, e.getMessage(), e,
                                eventAttrs(ops.size(), "attempt", String.valueOf(attempts)));
                    }
                    try {
                        clock.sleepMillis(retryPolicy.backoffMillis(attempts - 1));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RetryableFeedException("Interrupted during backoff", ie);
                    }
                    continue;
                }

                // Non-retryable OR retries exhausted -> DLQ + fail.
                metrics.add("feed.dlq", ops.size());
                for (FeedOperation entry : ops) {
                    writeDlq(entry, "submit_failed", e, attempts, false);
                    emitEvent(FeedEvent.Level.ERROR, "submit_failed", entry, e.getMessage(), e,
                            eventAttrs(ops.size(), "attempt", String.valueOf(attempts)));
                }
                setFatal(e);
                throw e;
            } catch (RuntimeException e) {
                if (inFlightIncremented) {
                    inFlight.addAndGet(-ops.size());
                }
                if (permitsAcquired > 0) {
                    releaseInFlightPermits(permitsAcquired);
                }
                RetryableFeedException wrapped = new RetryableFeedException("Submit failed: " + e.getMessage(), e);
                attempts++;
                recordCircuitFailure(ops, wrapped);
                if (attempts <= retryPolicy.maxRetries()) {
                    // Treat unexpected runtime exceptions like retryable failures.
                    metrics.add("feed.retry", ops.size());
                    for (FeedOperation entry : ops) {
                        emitEvent(FeedEvent.Level.WARN, "retrying_submit", entry, wrapped.getMessage(), wrapped,
                                eventAttrs(ops.size(), "attempt", String.valueOf(attempts)));
                    }
                    try {
                        clock.sleepMillis(retryPolicy.backoffMillis(attempts - 1));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RetryableFeedException("Interrupted during backoff", ie);
                    }
                    continue;
                }
                metrics.add("feed.dlq", ops.size());
                for (FeedOperation entry : ops) {
                    writeDlq(entry, "submit_failed", wrapped, attempts, false);
                    emitEvent(FeedEvent.Level.ERROR, "submit_failed", entry, wrapped.getMessage(), wrapped,
                            eventAttrs(ops.size(), "attempt", String.valueOf(attempts)));
                }
                setFatal(wrapped);
                throw wrapped;
            }
        }
    }

    private void submitAsyncAttempt(java.util.List<FeedOperation> ops, int attemptNumber) {
        // Async retry entry point scheduled by the retry scheduler.
        if (closed.get()) return;
        FeedException fatal = firstFatal.get();
        if (fatal != null) return;
        int permitsAcquired = 0;
        boolean inFlightIncremented = false;
        try {
            awaitCircuitClosed(ops);
            permitsAcquired = acquireInFlightPermits(ops.size());
            inFlight.addAndGet(ops.size());
            inFlightIncremented = true;
            long startMs = clock.nowMillis();
            CompletableFuture<Void> f;
            if (ops.size() > 1 && sink instanceof BatchOperationSink batchSink) {
                f = batchSink.submitBatch(ops);
            } else {
                f = sink.submit(ops.get(0));
            }
            final int permits = permitsAcquired;
            // Async completion is handled by the same callback as initial submit.
            f.whenComplete((ok, throwable) ->
                    handleAsyncCompletion(ops, attemptNumber, startMs, permits, throwable));
        } catch (FeedException e) {
            handleAsyncSubmitFailure(e, ops, attemptNumber, permitsAcquired, inFlightIncremented);
        } catch (RuntimeException e) {
            RetryableFeedException wrapped = new RetryableFeedException("Submit failed: " + e.getMessage(), e);
            handleAsyncSubmitFailure(wrapped, ops, attemptNumber, permitsAcquired, inFlightIncremented);
        }
    }

    private void handleAsyncCompletion(java.util.List<FeedOperation> ops, int attemptNumber, long startMs, int permits,
                                       Throwable throwable) {
        try {
            if (throwable != null) {
                // Async failure: unwrap and classify, then apply async retry or DLQ policy.
                Throwable root = unwrapCompletionException(throwable);
                if (root instanceof ConditionNotMetFeedException conditionNotMet) {
                    if (conditionNotMet.action() == ConditionNotMetFeedException.Action.LOG_ONLY) {
                        for (FeedOperation entry : ops) {
                            emitEvent(FeedEvent.Level.WARN, "condition_not_met", entry,
                                    conditionNotMet.getMessage(), conditionNotMet,
                                    eventAttrs(ops.size(), "action", "LOG_ONLY", "completion", "true"));
                        }
                        return;
                    }
                    if (conditionNotMet.action() == ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE) {
                        metrics.add("feed.dlq", ops.size());
                        for (FeedOperation entry : ops) {
                            writeDlq(entry, "condition_not_met", conditionNotMet, attemptNumber, true);
                            emitEvent(FeedEvent.Level.WARN, "condition_not_met", entry,
                                    conditionNotMet.getMessage(), conditionNotMet,
                                    eventAttrs(ops.size(), "action", "DLQ_AND_CONTINUE", "completion", "true"));
                        }
                        return;
                    }
                }
                FeedException failure = root instanceof FeedException feedException
                        ? feedException
                        : new RetryableFeedException("Async submit failed: " + root.getMessage(), root);
                recordCircuitFailureIfRetryable(ops, failure);
                if (shouldRetryAsync(failure, attemptNumber)) {
                    scheduleAsyncRetry(ops, attemptNumber + 1, failure);
                    return;
                }
                metrics.add("feed.completion_failure", ops.size());
                metrics.add("feed.dlq", ops.size());
                for (FeedOperation entry : ops) {
                    writeDlq(entry, "completion_submit_failed", failure, attemptNumber, true);
                    emitEvent(FeedEvent.Level.ERROR, "completion_submit_failed", entry, failure.getMessage(), failure,
                            eventAttrs(ops.size(), "attempt", String.valueOf(attemptNumber), "completion", "true"));
                }
                if (completionFailurePolicy == CompletionFailurePolicy.FAIL_FAST) {
                    setFatal(failure);
                }
            } else {
                // Async success: record metrics and close circuit if needed.
                recordCircuitSuccess(ops);
                metrics.add("feed.ok", ops.size());
                long durationMs = Math.max(0, clock.nowMillis() - startMs);
                for (FeedOperation entry : ops) {
                    metrics.time("feed.latency.ms", durationMs,
                            attrs("type", entry.type().name(), "batchSize", String.valueOf(ops.size())));
                }
            }
        } finally {
            // Always decrement in-flight count and release permits.
            inFlight.addAndGet(-ops.size());
            releaseInFlightPermits(permits);
        }
    }

    private void handleAsyncSubmitFailure(FeedException e, java.util.List<FeedOperation> ops, int attemptNumber,
                                        int permitsAcquired, boolean inFlightIncremented) {
        // Submit threw before returning a future; normalize to async policy flow.
        if (inFlightIncremented) {
            inFlight.addAndGet(-ops.size());
        }
        if (permitsAcquired > 0) {
            releaseInFlightPermits(permitsAcquired);
        }
        if (e instanceof ConditionNotMetFeedException conditionNotMet) {
            if (conditionNotMet.action() == ConditionNotMetFeedException.Action.LOG_ONLY) {
                for (FeedOperation entry : ops) {
                    emitEvent(FeedEvent.Level.WARN, "condition_not_met", entry,
                            conditionNotMet.getMessage(), conditionNotMet,
                            eventAttrs(ops.size(), "action", "LOG_ONLY", "completion", "true"));
                }
                return;
            }
            if (conditionNotMet.action() == ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE) {
                metrics.add("feed.dlq", ops.size());
                for (FeedOperation entry : ops) {
                    writeDlq(entry, "condition_not_met", conditionNotMet, attemptNumber, true);
                    emitEvent(FeedEvent.Level.WARN, "condition_not_met", entry,
                            conditionNotMet.getMessage(), conditionNotMet,
                            eventAttrs(ops.size(), "action", "DLQ_AND_CONTINUE", "completion", "true"));
                }
                return;
            }
        }
        recordCircuitFailureIfRetryable(ops, e);
        if (shouldRetryAsync(e, attemptNumber)) {
            // Async retry allowed; schedule attempt and return.
            scheduleAsyncRetry(ops, attemptNumber + 1, e);
            return;
        }
        metrics.add("feed.completion_failure", ops.size());
        metrics.add("feed.dlq", ops.size());
        for (FeedOperation entry : ops) {
            writeDlq(entry, "completion_submit_failed", e, attemptNumber, true);
            emitEvent(FeedEvent.Level.ERROR, "completion_submit_failed", entry, e.getMessage(), e,
                    eventAttrs(ops.size(), "attempt", String.valueOf(attemptNumber), "completion", "true"));
        }
        if (completionFailurePolicy == CompletionFailurePolicy.FAIL_FAST) {
            setFatal(e);
        }
    }

    private boolean shouldRetryAsync(FeedException failure, int attemptNumber) {
        // Async retry requires policy, retryable classification, and non-closed feeder.
        if (completionRetryPolicy == null || completionRetryPolicy.maxRetries() <= 0) {
            return false;
        }
        if (attemptNumber > completionRetryPolicy.maxRetries()) {
            return false;
        }
        if (!classifier.isRetryable(failure)) {
            return false;
        }
        return !closed.get() && firstFatal.get() == null;
    }

    private void scheduleAsyncRetry(java.util.List<FeedOperation> ops, int attemptNumber, FeedException failure) {
        if (asyncRetryScheduler == null) {
            return;
        }
        // Record retry event and schedule the next attempt.
        metrics.add("feed.completion_retry", ops.size());
        for (FeedOperation entry : ops) {
            emitEvent(FeedEvent.Level.WARN, "retrying_submit", entry, failure.getMessage(), failure,
                    eventAttrs(ops.size(), "attempt", String.valueOf(attemptNumber), "completion", "true"));
        }
        long delayMs = completionRetryPolicy.backoffMillis(attemptNumber - 1);
        try {
            asyncRetryScheduler.schedule(() -> submitAsyncAttempt(ops, attemptNumber), delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // Scheduler shutdown or saturated; treat as failure.
            handleAsyncSubmitFailure(new RetryableFeedException("Async retry scheduling failed: " + e.getMessage(), e),
                    ops, attemptNumber, 0, false);
        }
    }

    private void awaitCircuitClosed(java.util.List<FeedOperation> ops) throws FeedException {
        if (circuitBreaker == null || !circuitBreaker.enabled()) {
            return;
        }
        while (true) {
            if (draining.get()) {
                return;
            }
            FeedException fatal = firstFatal.get();
            if (fatal != null) {
                throw fatal;
            }
            long now = clock.nowMillis();
            if (circuitBreaker.allowRequest(now)) {
                return;
            }
            // Circuit is open: sleep in small chunks to allow shutdown checks.
            long remaining = circuitBreaker.remainingOpenMs(now);
            long sleepMs = remaining > 0 ? Math.min(remaining, 200) : 200;
            try {
                clock.sleepMillis(sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RetryableFeedException("Interrupted while waiting for circuit breaker", e);
            }
        }
    }

    private void recordCircuitFailureIfRetryable(java.util.List<FeedOperation> ops, FeedException failure) {
        if (circuitBreaker == null || !circuitBreaker.enabled()) {
            return;
        }
        if (!classifier.isRetryable(failure)) {
            return;
        }
        // Only retryable failures contribute to opening the circuit.
        recordCircuitFailure(ops, failure);
    }

    private void recordCircuitFailure(java.util.List<FeedOperation> ops, FeedException failure) {
        if (circuitBreaker == null || !circuitBreaker.enabled()) {
            return;
        }
        boolean opened = circuitBreaker.recordFailure(clock.nowMillis());
        if (opened) {
            metrics.inc("feed.circuit.open");
            FeedOperation op = ops.isEmpty() ? null : ops.get(0);
            emitEvent(FeedEvent.Level.WARN, "circuit_open", op,
                    "Circuit breaker opened", failure,
                    eventAttrs(ops.size()));
        }
    }

    private void recordCircuitSuccess(java.util.List<FeedOperation> ops) {
        if (circuitBreaker == null || !circuitBreaker.enabled()) {
            return;
        }
        boolean closed = circuitBreaker.recordSuccess();
        if (closed) {
            metrics.inc("feed.circuit.close");
            FeedOperation op = ops.isEmpty() ? null : ops.get(0);
            emitEvent(FeedEvent.Level.INFO, "circuit_closed", op,
                    "Circuit breaker closed", null,
                    eventAttrs(ops.size()));
        }
    }

    private void setFatal(FeedException e) {
        // Preserve the first fatal error to present a stable failure reason.
        if (firstFatal.compareAndSet(null, e)) {
            // Stop normal processing; worker will drain remaining items to DLQ.
            draining.set(true);
        }
    }

    private void writeDlq(FeedOperation op, String reason, Throwable error, int attempt, boolean async) {
        // Include diagnostic context to help root-cause DLQ entries.
        StringBuilder detail = new StringBuilder(reason)
                .append(": ").append(error == null ? "unknown" : error.getMessage())
                .append(" [attempt=").append(attempt)
                .append(" async=").append(async)
                .append(" ts=").append(clock.nowMillis())
                .append("]");
        try {
            dlq.write(op, detail.toString(), error);
        } catch (RuntimeException dlqError) {
            errorReporter.report("DeadLetterQueue write failed", dlqError);
            // If DLQ is configured to fail-fast, surface the error and stop the feeder.
            if (dlqFailurePolicy == DeadLetterQueueFailurePolicy.FAIL_FAST) {
                setFatal(new NonRetryableFeedException("DLQ write failed: " + dlqError.getMessage(), dlqError));
            }
        }
    }

    private void emitEvent(FeedEvent.Level level, String type, FeedOperation op, String message,
                           Throwable error, Map<String, String> attributes) {
        try {
            eventSink.emit(new FeedEvent(level, type, op, message, error, clock.nowMillis(), attributes));
        } catch (RuntimeException e) {
            // Never let event sink failures break the feeder.
            metrics.inc("feed.event.emit_failure");
            errorReporter.report("FeedEventSink emit failed for type=" + type
                    + " op=" + (op == null ? "null" : op.documentId()), e);
        }
    }

    private static Map<String, String> eventAttrs(int batchSize, String... keyValues) {
        // Standard event attributes include batchSize plus any event-specific fields.
        Map<String, String> map = new java.util.HashMap<>();
        map.put("batchSize", String.valueOf(batchSize));
        if (keyValues != null && keyValues.length > 0) {
            if (keyValues.length % 2 != 0) {
                throw new IllegalArgumentException("eventAttrs requires even number of key/value entries");
            }
            for (int i = 0; i < keyValues.length; i += 2) {
                map.put(keyValues[i], keyValues[i + 1]);
            }
        }
        return Map.copyOf(map);
    }

    private static Map<String, String> attrs(String... keyValues) {
        // Generic helper for metric tag maps.
        if (keyValues == null || keyValues.length == 0) {
            return Map.of();
        }
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("attrs requires even number of key/value entries");
        }
        Map<String, String> map = new java.util.HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return Map.copyOf(map);
    }

    private int acquireInFlightPermits(int count) throws FeedException {
        if (inFlightLimiter == null) return 0;
        int acquired = 0;
        while (true) {
            try {
                // Acquire permits one-by-one to allow deadline checks and interrupts.
                if (inFlightLimiter.tryAcquire(200, TimeUnit.MILLISECONDS)) {
                    acquired++;
                    if (acquired == count) {
                        return acquired;
                    }
                }
            } catch (InterruptedException e) {
                if (acquired > 0) {
                    inFlightLimiter.release(acquired);
                }
                Thread.currentThread().interrupt();
                throw new RetryableFeedException("Interrupted while waiting for in-flight permit", e);
            }
            if (closeDeadlineMs > 0 && clock.nowMillis() > closeDeadlineMs) {
                if (acquired > 0) {
                    inFlightLimiter.release(acquired);
                }
                // On close timeout, stop blocking and surface a failure.
                throw new NonRetryableFeedException("Timed out waiting for in-flight permit");
            }
        }
    }

    private void releaseInFlightPermits(int count) {
        if (inFlightLimiter != null) {
            inFlightLimiter.release(count);
        }
    }

    private java.util.List<FeedOperation> collectBatch(FeedOperation first) throws InterruptedException {
        if (maxBatchSize <= 1) {
            return java.util.List.of(first);
        }
        java.util.List<FeedOperation> batch = new java.util.ArrayList<>(maxBatchSize);
        batch.add(first);

        if (batchMaxWaitMs <= 0) {
            // No waiting: greedily drain up to batch size and return.
            queue.drainTo(batch, maxBatchSize - 1);
            return batch;
        }

        // Wait up to batchMaxWaitMs to fill the batch.
        long deadline = clock.nowMillis() + batchMaxWaitMs;
        while (batch.size() < maxBatchSize) {
            long remaining = deadline - clock.nowMillis();
            if (remaining <= 0) break;
            FeedOperation next = queue.poll(Math.min(remaining, 200), TimeUnit.MILLISECONDS);
            if (next == null) {
                if (clock.nowMillis() >= deadline) {
                    break;
                }
                continue;
            }
            batch.add(next);
        }
        return batch;
    }

    private static Throwable unwrapCompletionException(Throwable throwable) {
        // Flatten wrapped async failures for consistent classification.
        if (throwable instanceof CompletionException && throwable.getCause() != null) {
            return throwable.getCause();
        }
        if (throwable instanceof ExecutionException && throwable.getCause() != null) {
            return throwable.getCause();
        }
        return throwable;
    }
}
