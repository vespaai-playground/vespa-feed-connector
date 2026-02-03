package ai.vespa.example.feed.core.api;

public interface Metrics {
    /**
     * Implementations must be thread-safe. Calls can be made from worker threads,
     * completion threads, and producer threads.
     */
    void inc(String name);
    void add(String name, long value);
    void gauge(String name, long value);

    default void add(String name, long value, java.util.Map<String, String> tags) {
        add(name, value);
    }

    default void gauge(String name, long value, java.util.Map<String, String> tags) {
        gauge(name, value);
    }

    default void time(String name, long millis) {
    }

    default void time(String name, long millis, java.util.Map<String, String> tags) {
        time(name, millis);
    }
}
