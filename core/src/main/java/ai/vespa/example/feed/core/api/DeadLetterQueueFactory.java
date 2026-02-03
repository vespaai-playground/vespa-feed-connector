package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.ConfigurationException;

@FunctionalInterface
public interface DeadLetterQueueFactory {
    DeadLetterQueue create() throws ConfigurationException;
}
