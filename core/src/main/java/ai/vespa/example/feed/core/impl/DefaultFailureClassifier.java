package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FailureClassifier;
import ai.vespa.example.feed.core.errors.FeedException;
import ai.vespa.example.feed.core.errors.RetryableFeedException;

public class DefaultFailureClassifier implements FailureClassifier {
    @Override
    public boolean isRetryable(FeedException e) {
        return e instanceof RetryableFeedException;
    }
}
