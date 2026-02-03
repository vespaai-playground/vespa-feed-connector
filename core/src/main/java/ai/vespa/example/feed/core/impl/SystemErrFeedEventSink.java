package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedEvent;
import ai.vespa.example.feed.core.api.FeedEventSink;

import java.util.Map;

public class SystemErrFeedEventSink implements FeedEventSink {
    @Override
    public void emit(FeedEvent event) {
        if (event == null) return;
        StringBuilder line = new StringBuilder();
        line.append(event.level()).append(" ")
            .append(event.type())
            .append(" ts=").append(event.timestampMillis());
        if (event.operation() != null) {
            line.append(" opId=").append(event.operation().documentId());
        }
        if (event.message() != null && !event.message().isBlank()) {
            line.append(" msg=").append(event.message());
        }
        Map<String, String> attrs = event.attributes();
        if (attrs != null && !attrs.isEmpty()) {
            line.append(" attrs=").append(attrs);
        }
        if (event.error() != null) {
            line.append(" error=").append(event.error().getClass().getSimpleName())
                .append(": ").append(event.error().getMessage());
        }
        System.err.println(line);
    }
}
