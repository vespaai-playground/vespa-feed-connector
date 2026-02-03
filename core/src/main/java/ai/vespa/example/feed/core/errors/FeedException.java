package ai.vespa.example.feed.core.errors;

public class FeedException extends Exception {
    public FeedException(String message) { super(message); }
    public FeedException(String message, Throwable cause) { super(message, cause); }
}
