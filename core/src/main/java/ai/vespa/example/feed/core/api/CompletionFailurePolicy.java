package ai.vespa.example.feed.core.api;

/**
 * Policy for handling after-accept failures (submit future completion exceptions).
 */
public enum CompletionFailurePolicy {
    /**
     * Mark feeder as fatal on the first after-accept failure (default).
     */
    FAIL_FAST,
    /**
     * Write the failed operation to the DLQ and continue processing.
     */
    DLQ_AND_CONTINUE
}
