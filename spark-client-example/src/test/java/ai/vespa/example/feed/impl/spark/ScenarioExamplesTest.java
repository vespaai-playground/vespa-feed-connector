package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.CompletionFailurePolicy;
import ai.vespa.example.feed.core.api.CircuitBreakerConfig;
import ai.vespa.example.feed.core.api.DeadLetterQueueFailurePolicy;
import ai.vespa.example.feed.core.api.ErrorReporter;
import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.api.FeederFactory;
import ai.vespa.example.feed.core.impl.DefaultFailureClassifier;
import ai.vespa.example.feed.core.impl.DefaultRetryPolicy;
import ai.vespa.example.feed.core.impl.NoopDeadLetterQueue;
import ai.vespa.example.feed.core.impl.NoopMetrics;
import ai.vespa.example.feed.core.impl.QueueingFeederFactory;
import ai.vespa.example.feed.core.impl.SystemClock;
import ai.vespa.example.feed.core.impl.SystemErrFeedEventSink;
import ai.vespa.example.feed.impl.vespa.VespaAuth;
import ai.vespa.example.feed.impl.vespa.VespaFeedClientAdapter;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

@Disabled("Documentation-only examples; enable locally if you want to run them.")
public class ScenarioExamplesTest {
    @BeforeAll
    static void logDisabled() {
        System.out.println("Skipping ScenarioExamplesTest: documentation-only examples; remove @Disabled to run.");
    }

    private static SparkSession newSession(String name) {
        SparkSession spark = SparkSession.builder()
                .appName(name)
                .master("local[*]")
                .config("spark.sql.adaptive.enabled", "false")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        return spark;
    }

    @Test
    void minimalBatchExample() throws Exception {
        SparkSession spark = newSession("vespa-feed");
        try {
            List<Row> rows = Arrays.asList(
                    RowFactory.create("doc-1", "{\"title\":\"Hello\",\"year\":2024}"),
                    RowFactory.create("doc-2", "{\"title\":\"World\",\"year\":2025}")
            );
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json", DataTypes.StringType, false);
            Dataset<Row> dataset = spark.createDataFrame(rows, schema);

            SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .completionRetryPolicy(0, 200, 30_000) // optional (0 disables after-accept retries)
                    .circuitBreaker(5, 5_000)
                    .metrics("stdout") // local dev visibility
                    .build();

            FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
                    "example",
                    "example_doc",
                    "id",
                    "json"
            );
            SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
        } finally {
            spark.stop();
        }
    }

    @Test
    void prefixIdExample() throws Exception {
        SparkSession spark = newSession("vespa-feed-prefix");
        try {
            List<Row> rows = Arrays.asList(
                    RowFactory.create("a-123", "{\"title\":\"Hello\",\"year\":2024}")
            );
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json", DataTypes.StringType, false);
            Dataset<Row> dataset = spark.createDataFrame(rows, schema);

            FeedOperationMapper<Row> mapper = new RowIdPrefixFeedOperationMapper(
                    "id",
                    "json",
                    "id:music:album::"
            );

            SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
        } finally {
            spark.stop();
        }
    }

    @Test
    void customMapperExample() throws Exception {
        SparkSession spark = newSession("vespa-feed-custom");
        try {
            List<Row> rows = Arrays.asList(
                    RowFactory.create("doc-9", "{\"title\":\"Custom\",\"year\":2026}")
            );
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json_payload", DataTypes.StringType, false);
            Dataset<Row> dataset = spark.createDataFrame(rows, schema);

            FeedOperationMapper<Row> mapper = row -> new FeedOperation(
                    FeedOperation.Type.PUT,
                    "id:ns:doc::" + row.getAs("id"),
                    row.getAs("json_payload")
            );

            SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
        } finally {
            spark.stop();
        }
    }

    @Test
    void streamingFileSourceExample() throws Exception {
        SparkSession spark = newSession("vespa-feed-streaming");
        try {
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json", DataTypes.StringType, false);

            Dataset<Row> streamingDataset = spark.readStream()
                    .schema(schema)
                    .json("/tmp/vespa-input");

            SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
                    "example",
                    "example_doc",
                    "id",
                    "json"
            );
            SparkFeedConnector.feedStreaming(streamingDataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
        } finally {
            spark.stop();
        }
    }

    @Test
    void streamingWithCheckpointExample() throws Exception {
        SparkSession spark = newSession("vespa-feed-streaming-checkpoint");
        try {
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json", DataTypes.StringType, false);

            Dataset<Row> streamingDataset = spark.readStream()
                    .schema(schema)
                    .json("/tmp/vespa-input");

            SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
                    "example",
                    "example_doc",
                    "id",
                    "json"
            );

            streamingDataset.writeStream()
                    .foreachBatch((org.apache.spark.api.java.function.VoidFunction2<Dataset<Row>, Long>)
                            (batch, batchId) -> SparkFeedConnector.feed(batch, SparkFeedConnectorAssembler.buildFactory(config), mapper))
                    .option("checkpointLocation", "/tmp/vespa-checkpoints")
                    .start()
                    .processAllAvailable();
        } finally {
            spark.stop();
        }
    }

    @Test
    void kafkaSourceExample() throws Exception {
        SparkSession spark = newSession("vespa-feed-kafka");
        try {
            Dataset<Row> kafka = spark.readStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", "localhost:9092")
                    .option("subscribe", "vespa-input")
                    .option("startingOffsets", "latest")
                    .load();

            Dataset<Row> streamingDataset = kafka.selectExpr(
                    "CAST(key AS STRING) AS id",
                    "CAST(value AS STRING) AS json"
            );

            SparkFeedConnectorConfig config = SparkFeedConnectorConfig.builder(URI.create("http://localhost:8080"))
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
                    "example",
                    "example_doc",
                    "id",
                    "json"
            );
            SparkFeedConnector.feedStreaming(streamingDataset, SparkFeedConnectorAssembler.buildFactory(config), mapper);
        } finally {
            spark.stop();
        }
    }

    @Test
    void vespaAuthExamples() throws Exception {
        SparkSession spark = newSession("vespa-feed-auth");
        try {
            List<Row> rows = Arrays.asList(
                    RowFactory.create("doc-auth", "{\"title\":\"Auth\",\"year\":2026}")
            );
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json", DataTypes.StringType, false);
            Dataset<Row> dataset = spark.createDataFrame(rows, schema);

            FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
                    "example",
                    "example_doc",
                    "id",
                    "json"
            );

            SparkFeedConnectorConfig tokenConfig = SparkFeedConnectorConfig.builder(URI.create("https://your-endpoint"))
                    .token("vespa-access-token")
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            SparkFeedConnectorConfig mtlsConfig = SparkFeedConnectorConfig.builder(URI.create("https://your-endpoint"))
                    .mtls("/path/cert.pem", "/path/key.pem")
                    .maxInFlight(256)
                    .closeTimeoutMs(30_000)
                    .circuitBreaker(5, 5_000)
                    .build();

            SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(tokenConfig), mapper);
            SparkFeedConnector.feed(dataset, SparkFeedConnectorAssembler.buildFactory(mtlsConfig), mapper);
        } finally {
            spark.stop();
        }
    }

    @Test
    void customErrorReporterExample() throws Exception {
        SparkSession spark = newSession("vespa-feed-errors");
        try {
            List<Row> rows = Arrays.asList(
                    RowFactory.create("doc-42", "{\"title\":\"Errors\",\"year\":2026}")
            );
            StructType schema = new StructType()
                    .add("id", DataTypes.StringType, false)
                    .add("json", DataTypes.StringType, false);
            Dataset<Row> dataset = spark.createDataFrame(rows, schema);

            ErrorReporter errorReporter = (message, error) ->
                    System.out.println("[feed-infra] " + message + " (" + error.getClass().getSimpleName() + ")");

            FeederFactory factory = new QueueingFeederFactory(
                    50_000,
                    () -> new VespaFeedClientAdapter(URI.create("http://localhost:8080"), VespaAuth.none()),
                    new DefaultFailureClassifier(),
                    new DefaultRetryPolicy(3, 200, 30_000),
                    NoopDeadLetterQueue::new,
                    new NoopMetrics(),
                    new SystemClock(),
                    256,
                    30_000,
                    CompletionFailurePolicy.FAIL_FAST,
                    DeadLetterQueueFailurePolicy.IGNORE,
                    new SystemErrFeedEventSink(),
                    null,
                    CircuitBreakerConfig.safeDefaults(),
                    1,
                    0,
                    errorReporter
            );

            FeedOperationMapper<Row> mapper = new RowVespaIdFeedOperationMapper(
                    "example",
                    "example_doc",
                    "id",
                    "json"
            );

            SparkFeedConnector.feed(dataset, factory, mapper);
        } finally {
            spark.stop();
        }
    }
}
