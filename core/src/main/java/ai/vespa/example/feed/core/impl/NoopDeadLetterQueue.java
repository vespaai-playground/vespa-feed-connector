package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.DeadLetterQueue;
import ai.vespa.example.feed.core.api.FeedOperation;

public class NoopDeadLetterQueue implements DeadLetterQueue {
    @Override public void write(FeedOperation op, String reason, Throwable error) {}
    @Override public void close() {}
}
