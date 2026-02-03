package ai.vespa.example.feed.impl.spark;

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SparkFeedConnectorConfigTest {
    @Test
    void builderAppliesDefaults() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080")).build();

        assertEquals(50_000, config.queueCapacity());
        assertEquals(6, config.maxRetries());
        assertEquals(200, config.baseBackoffMs());
        assertEquals(30_000, config.maxBackoffMs());
        assertEquals(0, config.completionMaxRetries());
        assertEquals(200, config.completionBaseBackoffMs());
        assertEquals(30_000, config.completionMaxBackoffMs());
        assertEquals(5, config.circuitFailureThreshold());
        assertEquals(5_000, config.circuitOpenDurationMs());
        assertEquals(1, config.dlqFlushEveryN());
        assertEquals(0, config.dlqFlushIntervalMs());
        assertEquals(256, config.maxInFlight());
        assertEquals(30_000, config.closeTimeoutMs());
        assertEquals("FAIL_FAST", config.completionFailurePolicy());
        assertEquals("IGNORE", config.dlqFailurePolicy());
        assertEquals("FAIL", config.conditionNotMetPolicy());
        assertEquals("stderr", config.eventSink());
        assertEquals(null, config.operationTimeoutMs());
        assertEquals(null, config.operationRoute());
        assertEquals(null, config.operationTraceLevel());
        assertEquals(1, config.batchSize());
        assertEquals(0, config.batchMaxWaitMs());
    }

    @Test
    void builderOverridesValues() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .queueCapacity(10)
                .retryPolicy(1, 5, 9)
                .completionRetryPolicy(2, 7, 11)
                .circuitBreaker(3, 7_000)
                .dlqPath("/tmp/dlq.txt")
                .dlqBuffering(25, 500)
                .maxInFlight(3)
                .closeTimeoutMs(5000)
                .completionFailurePolicy("DLQ_AND_CONTINUE")
                .dlqFailurePolicy("FAIL_FAST")
                .conditionNotMetPolicy("IGNORE")
                .eventSink("noop")
                .operationTimeoutMs(1500L)
                .operationRoute("routeA")
                .operationTraceLevel(2)
                .batchSize(25)
                .batchMaxWaitMs(15)
                .build();

        assertEquals(10, config.queueCapacity());
        assertEquals(1, config.maxRetries());
        assertEquals(5, config.baseBackoffMs());
        assertEquals(9, config.maxBackoffMs());
        assertEquals(2, config.completionMaxRetries());
        assertEquals(7, config.completionBaseBackoffMs());
        assertEquals(11, config.completionMaxBackoffMs());
        assertEquals(3, config.circuitFailureThreshold());
        assertEquals(7_000, config.circuitOpenDurationMs());
        assertEquals("/tmp/dlq.txt", config.dlqPath());
        assertEquals(25, config.dlqFlushEveryN());
        assertEquals(500, config.dlqFlushIntervalMs());
        assertEquals(3, config.maxInFlight());
        assertEquals(5000, config.closeTimeoutMs());
        assertEquals("DLQ_AND_CONTINUE", config.completionFailurePolicy());
        assertEquals("FAIL_FAST", config.dlqFailurePolicy());
        assertEquals("IGNORE", config.conditionNotMetPolicy());
        assertEquals("noop", config.eventSink());
        assertEquals(1500L, config.operationTimeoutMs());
        assertEquals("routeA", config.operationRoute());
        assertEquals(2, config.operationTraceLevel());
        assertEquals(25, config.batchSize());
        assertEquals(15, config.batchMaxWaitMs());
    }
}
