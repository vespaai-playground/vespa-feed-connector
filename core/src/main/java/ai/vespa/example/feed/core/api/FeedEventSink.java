package ai.vespa.example.feed.core.api;

@FunctionalInterface
public interface FeedEventSink {
    /**
     * Implementations must be thread-safe. Calls can be made from worker threads,
     * completion threads, and producer threads.
     */
    void emit(FeedEvent event);
}
