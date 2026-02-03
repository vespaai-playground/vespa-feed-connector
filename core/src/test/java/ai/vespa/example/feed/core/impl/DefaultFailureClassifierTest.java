package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.errors.NonRetryableFeedException;
import ai.vespa.example.feed.core.errors.RetryableFeedException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultFailureClassifierTest {
    @Test
    void recognizesRetryableExceptions() {
        DefaultFailureClassifier classifier = new DefaultFailureClassifier();
        assertTrue(classifier.isRetryable(new RetryableFeedException("retry")));
    }

    @Test
    void rejectsNonRetryableExceptions() {
        DefaultFailureClassifier classifier = new DefaultFailureClassifier();
        assertFalse(classifier.isRetryable(new NonRetryableFeedException("nope")));
    }
}
