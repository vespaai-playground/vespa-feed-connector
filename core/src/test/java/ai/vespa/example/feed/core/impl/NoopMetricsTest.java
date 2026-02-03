package ai.vespa.example.feed.core.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class NoopMetricsTest {
    @Test
    void metricsMethodsDoNotThrow() {
        NoopMetrics metrics = new NoopMetrics();
        assertDoesNotThrow(() -> metrics.inc("count"));
        assertDoesNotThrow(() -> metrics.add("bytes", 10));
        assertDoesNotThrow(() -> metrics.gauge("queue", 1));
    }
}
