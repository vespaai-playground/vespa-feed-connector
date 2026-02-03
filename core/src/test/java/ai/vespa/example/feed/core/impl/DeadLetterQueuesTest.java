package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.DeadLetterQueue;
import ai.vespa.example.feed.core.api.ErrorReporter;
import ai.vespa.example.feed.core.api.FeedOperation;
import java.io.OutputStream;
import java.io.PrintStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class DeadLetterQueuesTest {
    private static PrintStream originalErr;

    @BeforeAll
    static void suppressErr() {
        originalErr = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream()));
    }

    @Test
    void strictReturnsDelegate() {
        DeadLetterQueue delegate = new DeadLetterQueue() {
            @Override
            public void write(FeedOperation op, String reason, Throwable error) {
            }

            @Override
            public void close() {
            }
        };

        assertSame(delegate, DeadLetterQueues.strict(delegate));
    }

    @Test
    void bestEffortSwallowsWriteAndCloseFailures() {
        DeadLetterQueue delegate = new DeadLetterQueue() {
            @Override
            public void write(FeedOperation op, String reason, Throwable error) {
                throw new RuntimeException("boom");
            }

            @Override
            public void close() {
                throw new RuntimeException("boom");
            }
        };

        DeadLetterQueue bestEffort = DeadLetterQueues.bestEffort(delegate);
        assertDoesNotThrow(() -> bestEffort.write(null, "reason", null));
        assertDoesNotThrow(bestEffort::close);
    }

    @Test
    void bestEffortPassesThroughOnSuccess() {
        class CountingDlq implements DeadLetterQueue {
            int writes;
            int closes;

            @Override
            public void write(FeedOperation op, String reason, Throwable error) {
                writes++;
            }

            @Override
            public void close() {
                closes++;
            }
        }

        CountingDlq delegate = new CountingDlq();
        DeadLetterQueue bestEffort = DeadLetterQueues.bestEffort(delegate);
        bestEffort.write(null, "reason", null);
        bestEffort.close();

        assertEquals(1, delegate.writes);
        assertEquals(1, delegate.closes);
    }

    @Test
    void bestEffortUsesCustomErrorReporter() {
        class CountingReporter implements ErrorReporter {
            int count;

            @Override
            public void report(String message, Throwable error) {
                count++;
            }
        }

        DeadLetterQueue delegate = new DeadLetterQueue() {
            @Override
            public void write(FeedOperation op, String reason, Throwable error) {
                throw new RuntimeException("boom");
            }

            @Override
            public void close() {
                throw new RuntimeException("boom");
            }
        };

        CountingReporter reporter = new CountingReporter();
        DeadLetterQueue bestEffort = DeadLetterQueues.bestEffort(delegate, reporter);
        bestEffort.write(null, "reason", null);
        bestEffort.close();

        assertEquals(2, reporter.count);
    }
}
