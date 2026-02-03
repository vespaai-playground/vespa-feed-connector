package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.CircuitBreakerConfig;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SimpleCircuitBreakerTest {
    @Test
    void disabledBreakerAlwaysAllows() {
        SimpleCircuitBreaker breaker = new SimpleCircuitBreaker(CircuitBreakerConfig.disabled());
        assertTrue(breaker.allowRequest(0));
        assertTrue(breaker.allowRequest(100));
        assertFalse(breaker.recordFailure(0));
        assertFalse(breaker.recordSuccess());
    }

    @Test
    void opensAfterThresholdAndClosesOnSuccess() {
        SimpleCircuitBreaker breaker = new SimpleCircuitBreaker(new CircuitBreakerConfig(2, 100));

        assertTrue(breaker.allowRequest(0));
        assertFalse(breaker.recordFailure(0)); // 1st failure
        assertTrue(breaker.allowRequest(1));
        assertTrue(breaker.recordFailure(1));  // 2nd failure opens

        assertFalse(breaker.allowRequest(2));
        assertFalse(breaker.allowRequest(50));
        assertTrue(breaker.allowRequest(150)); // half-open probe allowed
        assertTrue(breaker.recordSuccess());   // closes breaker

        assertTrue(breaker.allowRequest(151));
    }

    @Test
    void halfOpenFailureReopens() {
        SimpleCircuitBreaker breaker = new SimpleCircuitBreaker(new CircuitBreakerConfig(1, 50));

        assertTrue(breaker.allowRequest(0));
        assertTrue(breaker.recordFailure(0)); // opens immediately
        assertFalse(breaker.allowRequest(10));
        assertTrue(breaker.allowRequest(60)); // half-open
        assertTrue(breaker.recordFailure(60)); // reopens
        assertFalse(breaker.allowRequest(70));
    }
}
