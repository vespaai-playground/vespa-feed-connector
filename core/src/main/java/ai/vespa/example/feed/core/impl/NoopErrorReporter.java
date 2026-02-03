package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.ErrorReporter;

public final class NoopErrorReporter implements ErrorReporter {
    @Override
    public void report(String message, Throwable error) {
    }
}
