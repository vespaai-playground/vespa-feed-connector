package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.ConfigurationException;

public interface FeederFactory {
    Feeder create() throws ConfigurationException;
}
