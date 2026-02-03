package ai.vespa.example.feed.core.errors;

public class NonRetryableFeedException extends FeedException {
    public NonRetryableFeedException(String message, Throwable cause) { super(message, cause); }
    public NonRetryableFeedException(String message) { super(message); }
}
