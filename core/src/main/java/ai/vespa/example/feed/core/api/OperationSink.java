package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.FeedException;
import java.io.Closeable;
import java.util.concurrent.CompletableFuture;

public interface OperationSink extends Closeable {
    /**
     * Submit an operation asynchronously.
     * The returned future must complete exceptionally on failure.
     */
    CompletableFuture<Void> submit(FeedOperation op) throws FeedException;

    /** Optional hook for stats. */
    default String stats() { return ""; }

    @Override
    void close();
}
