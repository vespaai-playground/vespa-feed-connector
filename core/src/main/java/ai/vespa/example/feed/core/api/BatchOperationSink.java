package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.FeedException;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Optional sink that can handle multiple operations in a single async submission.
 * If used, QueueingFeeder may submit batches instead of single ops.
 */
public interface BatchOperationSink extends OperationSink {
    CompletableFuture<Void> submitBatch(List<FeedOperation> ops) throws FeedException;
}
