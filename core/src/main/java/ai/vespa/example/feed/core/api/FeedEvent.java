package ai.vespa.example.feed.core.api;

import java.util.Collections;
import java.util.Map;

public final class FeedEvent {
    public enum Level { INFO, WARN, ERROR }

    private final Level level;
    private final String type;
    private final FeedOperation operation;
    private final String message;
    private final Throwable error;
    private final long timestampMillis;
    private final Map<String, String> attributes;

    public FeedEvent(Level level,
                     String type,
                     FeedOperation operation,
                     String message,
                     Throwable error,
                     long timestampMillis,
                     Map<String, String> attributes) {
        this.level = level == null ? Level.INFO : level;
        this.type = type == null ? "unknown" : type;
        this.operation = operation;
        this.message = message;
        this.error = error;
        this.timestampMillis = timestampMillis;
        this.attributes = attributes == null ? Collections.emptyMap() : Collections.unmodifiableMap(attributes);
    }

    public Level level() {
        return level;
    }

    public String type() {
        return type;
    }

    public FeedOperation operation() {
        return operation;
    }

    public String message() {
        return message;
    }

    public Throwable error() {
        return error;
    }

    public long timestampMillis() {
        return timestampMillis;
    }

    public Map<String, String> attributes() {
        return attributes;
    }
}
