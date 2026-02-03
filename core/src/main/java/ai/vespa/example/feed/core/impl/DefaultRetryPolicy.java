package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.RetryPolicy;

import java.util.concurrent.ThreadLocalRandom;

public class DefaultRetryPolicy implements RetryPolicy {
    private final int maxRetries;
    private final long baseMs;
    private final long maxMs;

    public DefaultRetryPolicy(int maxRetries, long baseMs, long maxMs) {
        this.maxRetries = maxRetries;
        this.baseMs = baseMs;
        this.maxMs = maxMs;
    }

    @Override public int maxRetries() { return maxRetries; }

    @Override
    public long backoffMillis(int attempt) {
        long exp = baseMs * (1L << Math.min(attempt, 16));
        long capped = Math.min(maxMs, exp);
        long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1, capped / 4));
        return Math.min(maxMs, capped + jitter);
    }
}
