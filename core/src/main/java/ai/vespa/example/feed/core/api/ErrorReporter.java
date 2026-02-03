package ai.vespa.example.feed.core.api;

/**
 * Optional error reporting hook for internal/infra failures (e.g., DLQ write/close, event sink emit errors).
 * Implementations must be thread-safe.
 */
public interface ErrorReporter {
    void report(String message, Throwable error);
}
