package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.MappingException;

public interface FeedOperationMapper<T> {
    FeedOperation map(T message) throws MappingException;
}
