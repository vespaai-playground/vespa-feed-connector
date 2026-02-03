package ai.vespa.example.feed.core.errors;

public class RetryableFeedException extends FeedException {
    public RetryableFeedException(String message, Throwable cause) { super(message, cause); }
    public RetryableFeedException(String message) { super(message); }
}
