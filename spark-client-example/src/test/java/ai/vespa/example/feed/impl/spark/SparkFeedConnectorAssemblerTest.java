package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.errors.ConfigurationException;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertThrows;

class SparkFeedConnectorAssemblerTest {
    @Test
    void buildConfigRequiresEndpoint() {
        Properties props = new Properties();
        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildConfig(props));
    }

    @Test
    void buildConfigRejectsInvalidInts() {
        Properties props = new Properties();
        props.setProperty(SparkFeedConnectorConfigKeys.ENDPOINT, "http://localhost:8080");
        props.setProperty(SparkFeedConnectorConfigKeys.QUEUE_CAPACITY, "nope");

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildConfig(props));
    }

    @Test
    void buildFactoryRejectsTokenAndMtlsTogether() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .token("token")
                .mtls("/tmp/cert", "/tmp/key")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidBackoffRange() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .retryPolicy(1, 1000, 10)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidAsyncBackoffRange() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .completionRetryPolicy(1, 1000, 10)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidCircuitBreakerConfig() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .circuitBreaker(0, 5000)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidAsyncPolicy() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .completionFailurePolicy("nope")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidDlqPolicy() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .dlqFailurePolicy("nope")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidConditionNotMetPolicy() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .conditionNotMetPolicy("nope")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidEventSink() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .eventSink("nope")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidErrorReporter() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .errorReporter("nope")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryAcceptsSlf4jErrorReporter() throws Exception {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .errorReporter("slf4j")
                .build();

        SparkFeedConnectorAssembler.buildFactory(config);
    }

    @Test
    void buildFactoryRejectsInvalidMetrics() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .metrics("nope")
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryAcceptsSlf4jMetrics() throws Exception {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .metrics("slf4j")
                .build();

        SparkFeedConnectorAssembler.buildFactory(config);
    }

    @Test
    void buildFactoryRejectsInvalidDlqFlushEvery() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .dlqBuffering(0, 0)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidDlqFlushInterval() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .dlqBuffering(10, -1)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryAcceptsSlf4jEventSink() throws Exception {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .eventSink("slf4j")
                .build();

        SparkFeedConnectorAssembler.buildFactory(config);
    }

    @Test
    void buildFactoryRejectsNegativeOperationTimeout() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .operationTimeoutMs(-1L)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsNegativeOperationTraceLevel() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .operationTraceLevel(-1)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsInvalidBatchSize() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .batchSize(0)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }

    @Test
    void buildFactoryRejectsNegativeBatchMaxWait() {
        SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                .batchMaxWaitMs(-1)
                .build();

        assertThrows(ConfigurationException.class, () -> SparkFeedConnectorAssembler.buildFactory(config));
    }
}
