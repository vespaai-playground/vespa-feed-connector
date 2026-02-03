package ai.vespa.example.feed.impl.vespa;

import ai.vespa.feed.client.FeedClient;

import java.nio.file.Path;
import java.util.function.Supplier;

interface FeedClientBuilderFacade {
    void setCertificate(Path certificate, Path key);

    void addRequestHeader(String name, String value);

    void addRequestHeader(String name, Supplier<String> valueSupplier);

    FeedClient build();
}
