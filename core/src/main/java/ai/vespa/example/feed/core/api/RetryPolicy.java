package ai.vespa.example.feed.core.api;

public interface RetryPolicy {
    int maxRetries();
    long backoffMillis(int attempt); // attempt starts from 0
}
