package ai.vespa.example.feed.core.api;

/**
 * Policy for handling DLQ write failures.
 */
public enum DeadLetterQueueFailurePolicy {
    /**
     * Ignore DLQ write failures (best effort).
     */
    IGNORE,
    /**
     * Mark the feeder as fatal if DLQ write fails.
     */
    FAIL_FAST
}
