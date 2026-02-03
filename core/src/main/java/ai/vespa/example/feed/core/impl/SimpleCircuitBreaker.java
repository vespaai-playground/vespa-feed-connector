package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.CircuitBreakerConfig;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class SimpleCircuitBreaker {
    private final int failureThreshold;
    private final long openDurationMs;
    private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
    private final AtomicLong openUntilMs = new AtomicLong(0);
    private final AtomicBoolean halfOpenInFlight = new AtomicBoolean(false);

    SimpleCircuitBreaker(CircuitBreakerConfig config) {
        this.failureThreshold = config.failureThreshold();
        this.openDurationMs = config.openDurationMs();
    }

    boolean enabled() {
        return failureThreshold > 0 && openDurationMs > 0;
    }

    boolean allowRequest(long nowMs) {
        if (!enabled()) {
            return true;
        }
        long openUntil = openUntilMs.get();
        if (openUntil == 0) {
            return true;
        }
        if (openUntil > nowMs) {
            return false;
        }
        return halfOpenInFlight.compareAndSet(false, true);
    }

    long remainingOpenMs(long nowMs) {
        long openUntil = openUntilMs.get();
        if (openUntil == 0) {
            return 0;
        }
        return Math.max(0, openUntil - nowMs);
    }

    boolean recordSuccess() {
        if (!enabled()) {
            return false;
        }
        consecutiveFailures.set(0);
        if (openUntilMs.get() > 0 || halfOpenInFlight.get()) {
            openUntilMs.set(0);
            halfOpenInFlight.set(false);
            return true;
        }
        return false;
    }

    boolean recordFailure(long nowMs) {
        if (!enabled()) {
            return false;
        }
        if (halfOpenInFlight.get()) {
            halfOpenInFlight.set(false);
            consecutiveFailures.set(0);
            return open(nowMs);
        }
        int failures = consecutiveFailures.incrementAndGet();
        if (failures >= failureThreshold) {
            consecutiveFailures.set(0);
            return open(nowMs);
        }
        return false;
    }

    private boolean open(long nowMs) {
        long openUntil = openUntilMs.get();
        long newUntil = nowMs + openDurationMs;
        if (openUntil > nowMs) {
            if (newUntil > openUntil) {
                openUntilMs.compareAndSet(openUntil, newUntil);
            }
            return false;
        }
        openUntilMs.set(newUntil);
        return true;
    }
}
