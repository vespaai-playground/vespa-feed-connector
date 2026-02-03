package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedEvent;
import ai.vespa.example.feed.core.api.FeedEventSink;

public class NoopFeedEventSink implements FeedEventSink {
    @Override
    public void emit(FeedEvent event) {
    }
}
