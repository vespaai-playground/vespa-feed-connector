package ai.vespa.example.feed.core.api;

import java.io.Serializable;

/** A single operation to be sent to Vespa (or any sink). */
public record FeedOperation(
        Type type,
        String documentId,
        String payloadJson // null allowed for REMOVE
) implements Serializable {
    public enum Type { PUT, UPDATE, REMOVE }
}
