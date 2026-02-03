package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.DeadLetterQueue;
import ai.vespa.example.feed.core.api.ErrorReporter;
import ai.vespa.example.feed.core.api.FeedOperation;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;

public class LocalFileDeadLetterQueue implements DeadLetterQueue {
    private final Path path;
    private final BufferedWriter writer;
    private final boolean failOnError;
    private final int flushEveryN;
    private final long flushIntervalMs;
    private long lastFlushMs;
    private int pendingWrites;
    private final ErrorReporter errorReporter;

    public LocalFileDeadLetterQueue(Path path) throws IOException {
        this(path, true);
    }

    public LocalFileDeadLetterQueue(Path path, boolean failOnError) throws IOException {
        this(path, failOnError, 1, 0);
    }

    public LocalFileDeadLetterQueue(Path path, boolean failOnError, int flushEveryN, long flushIntervalMs)
            throws IOException {
        this(path, failOnError, flushEveryN, flushIntervalMs, new SystemErrErrorReporter());
    }

    public LocalFileDeadLetterQueue(Path path, boolean failOnError, int flushEveryN, long flushIntervalMs,
                                    ErrorReporter errorReporter) throws IOException {
        this.path = path;
        this.failOnError = failOnError;
        this.flushEveryN = Math.max(1, flushEveryN);
        this.flushIntervalMs = Math.max(0, flushIntervalMs);
        this.lastFlushMs = System.currentTimeMillis();
        this.errorReporter = errorReporter == null ? new SystemErrErrorReporter() : errorReporter;
        Path parent = path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.writer = Files.newBufferedWriter(
                path,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        );
    }

    @Override
    public synchronized void write(FeedOperation op, String reason, Throwable error) {
        try {
            writer.write("ts=" + Instant.now());
            writer.write("\treason=" + safe(reason));
            writer.write("\toperation=" + safe(op));
            writer.write("\terror=" + safe(error));
            writer.newLine();
            pendingWrites++;
            maybeFlush();
        } catch (IOException e) {
            if (failOnError) {
                throw new RuntimeException("LocalFileDeadLetterQueue write failed: " + e.getMessage(), e);
            }
            errorReporter.report("LocalFileDeadLetterQueue write failed", e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            writer.flush();
            writer.close();
        } catch (IOException e) {
            if (failOnError) {
                throw new RuntimeException("LocalFileDeadLetterQueue close failed: " + e.getMessage(), e);
            }
            errorReporter.report("LocalFileDeadLetterQueue close failed", e);
        }
    }

    private void maybeFlush() throws IOException {
        if (pendingWrites >= flushEveryN) {
            doFlush();
            return;
        }
        if (flushIntervalMs > 0) {
            long now = System.currentTimeMillis();
            if (now - lastFlushMs >= flushIntervalMs) {
                doFlush();
            }
        }
    }

    private void doFlush() throws IOException {
        writer.flush();
        pendingWrites = 0;
        lastFlushMs = System.currentTimeMillis();
    }

    private static String safe(Object value) {
        if (value == null) return "null";
        String s = String.valueOf(value);
        return s.replace('\n', ' ').replace('\r', ' ');
    }
}
