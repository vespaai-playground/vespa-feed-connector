package ai.vespa.example.feed.core.api;

public final class CircuitBreakerConfig {
    private final int failureThreshold;
    private final long openDurationMs;

    public CircuitBreakerConfig(int failureThreshold, long openDurationMs) {
        this.failureThreshold = failureThreshold;
        this.openDurationMs = openDurationMs;
    }

    public static CircuitBreakerConfig safeDefaults() {
        return new CircuitBreakerConfig(5, 5_000);
    }

    public static CircuitBreakerConfig disabled() {
        return new CircuitBreakerConfig(0, 0);
    }

    public int failureThreshold() {
        return failureThreshold;
    }

    public long openDurationMs() {
        return openDurationMs;
    }

    public boolean enabled() {
        return failureThreshold > 0 && openDurationMs > 0;
    }
}
