package ai.vespa.example.feed.core.api;

import java.io.Closeable;

public interface DeadLetterQueue extends Closeable {
    void write(FeedOperation op, String reason, Throwable error);

    @Override
    void close();
}
