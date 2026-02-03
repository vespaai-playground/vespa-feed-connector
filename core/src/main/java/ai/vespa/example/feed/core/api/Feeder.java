package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.FeedException;

public interface Feeder extends AutoCloseable {
    /** Enqueue an operation; may block (backpressure). */
    void enqueue(FeedOperation op) throws FeedException, InterruptedException;

    /** Drain + wait for in-flight to finish, then close. */
    @Override
    void close() throws FeedException;
}
