package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.DeadLetterQueue;
import ai.vespa.example.feed.core.api.ErrorReporter;
import ai.vespa.example.feed.core.api.FeedOperation;

public final class DeadLetterQueues {
    private DeadLetterQueues() {}

    public static DeadLetterQueue strict(DeadLetterQueue delegate) {
        return delegate;
    }

    public static DeadLetterQueue bestEffort(DeadLetterQueue delegate) {
        return bestEffort(delegate, new SystemErrErrorReporter());
    }

    public static DeadLetterQueue bestEffort(DeadLetterQueue delegate, ErrorReporter errorReporter) {
        ErrorReporter reporter = errorReporter == null ? new SystemErrErrorReporter() : errorReporter;
        return new DeadLetterQueue() {
            @Override
            public void write(FeedOperation op, String reason, Throwable error) {
                try {
                    delegate.write(op, reason, error);
                } catch (RuntimeException e) {
                    reporter.report("DeadLetterQueue write failed", e);
                }
            }

            @Override
            public void close() {
                try {
                    delegate.close();
                } catch (RuntimeException e) {
                    reporter.report("DeadLetterQueue close failed", e);
                }
            }
        };
    }
}
