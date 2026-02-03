package ai.vespa.example.feed.core.errors;

public class MappingException extends NonRetryableFeedException {
    public MappingException(String message, Throwable cause) { super(message, cause); }
    public MappingException(String message) { super(message); }
}
