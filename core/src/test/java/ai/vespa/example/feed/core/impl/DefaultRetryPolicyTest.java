package ai.vespa.example.feed.core.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultRetryPolicyTest {
    @Test
    void backoffIsWithinExpectedRange() {
        DefaultRetryPolicy policy = new DefaultRetryPolicy(2, 100, 250);

        long first = policy.backoffMillis(0);
        assertTrue(first >= 100 && first < 125, "first backoff should include jitter within range");

        long capped = policy.backoffMillis(2);
        assertEquals(250, capped);
    }

    @Test
    void exposesMaxRetries() {
        DefaultRetryPolicy policy = new DefaultRetryPolicy(5, 10, 20);
        assertEquals(5, policy.maxRetries());
    }
}
