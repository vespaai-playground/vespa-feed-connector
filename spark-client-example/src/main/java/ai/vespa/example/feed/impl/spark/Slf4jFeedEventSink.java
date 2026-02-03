package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedEvent;
import ai.vespa.example.feed.core.api.FeedEventSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Slf4jFeedEventSink implements FeedEventSink {
    private static final Logger logger = LoggerFactory.getLogger("ai.vespa.feed");

    @Override
    public void emit(FeedEvent event) {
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

        switch (event.level()) {
            case ERROR -> logger.error(message.toString(), event.error());
            case WARN -> logger.warn(message.toString(), event.error());
            case INFO -> logger.info(message.toString(), event.error());
        }
    }
}
