package ai.vespa.example.feed.core.api;

import ai.vespa.example.feed.core.errors.FeedException;

public interface FailureClassifier {
    boolean isRetryable(FeedException e);
}
