package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.DeadLetterQueue;
import ai.vespa.example.feed.core.api.FeedOperation;

import java.util.Objects;

/**
 * Minimal S3 DLQ example stub.
 *
 * This class is intentionally dependency-free. Provide your own writer that
 * uses the AWS SDK (or any S3-compatible client) to persist the entry.
 */
public final class S3DeadLetterQueue implements DeadLetterQueue {

    @FunctionalInterface
    public interface S3Writer {
        void write(String bucket, String key, FeedOperation op, String detail, Throwable error);
    }

    private final String bucket;
    private final String keyPrefix;
    private final S3Writer writer;

    public S3DeadLetterQueue(String bucket, String keyPrefix, S3Writer writer) {
        this.bucket = Objects.requireNonNull(bucket, "bucket");
        this.keyPrefix = keyPrefix == null ? "" : keyPrefix;
        this.writer = Objects.requireNonNull(writer, "writer");
    }

    @Override
    public void write(FeedOperation op, String detail, Throwable error) {
        String id = op == null ? "null" : op.documentId();
        String key = keyPrefix + id + "-" + System.currentTimeMillis() + ".json";
        writer.write(bucket, key, op, detail, error);
    }

    @Override
    public void close() {
    }
}
