package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.ErrorReporter;

public final class SystemErrErrorReporter implements ErrorReporter {
    @Override
    public void report(String message, Throwable error) {
        String suffix = error == null ? "" : (": " + error.getMessage());
        System.err.println(message + suffix);
    }
}
