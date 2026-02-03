package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedEvent;
import ai.vespa.example.feed.core.api.FeedEventSink;

import java.util.logging.Level;
import java.util.logging.Logger;

public class JulFeedEventSink implements FeedEventSink {
    private static final Logger logger = Logger.getLogger("ai.vespa.feed");

    @Override
    public void emit(FeedEvent event) {
        Level level = switch (event.level()) {
            case ERROR -> Level.SEVERE;
            case WARN -> Level.WARNING;
            case INFO -> Level.INFO;
        };
        StringBuilder message = new StringBuilder();
        message.append(event.type());
        if (event.operation() != null) {
            message.append(" op=").append(event.operation().type())
                   .append(" id=").append(event.operation().documentId());
        }
        if (event.attributes() != null && !event.attributes().isEmpty()) {
            message.append(" attrs=").append(event.attributes());
        }
        if (event.message() != null && !event.message().isBlank()) {
            message.append(" msg=").append(event.message());
        }
        logger.log(level, message.toString(), event.error());
    }
}
