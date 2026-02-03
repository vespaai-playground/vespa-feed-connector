package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.api.Feeder;
import ai.vespa.example.feed.core.api.FeederFactory;
import ai.vespa.example.feed.core.errors.FeedException;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.*;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.apache.spark.util.LongAccumulator;

import java.util.Arrays;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.Serializable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SparkFeedConnectorIntegrationTest {
    private static SparkSession spark;
    private static Path checkpointDir;

    @BeforeAll
    static void startSpark() {
        try {
            checkpointDir = Files.createTempDirectory("spark-checkpoint");
        } catch (Exception e) {
            throw new RuntimeException("Failed to create checkpoint directory", e);
        }
        spark = SparkSession.builder()
                .appName("spark-feeder-integration-test")
                .master("local[1]")
                .config("spark.sql.shuffle.partitions", "1")
                .config("spark.sql.adaptive.enabled", "false")
                .config("spark.sql.streaming.checkpointLocation", checkpointDir.toString())
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
    }

    @AfterAll
    static void stopSpark() {
        if (spark != null) {
            spark.stop();
        }
        if (checkpointDir != null) {
            try {
                Files.walk(checkpointDir)
                        .sorted((a, b) -> b.compareTo(a))
                        .forEach(path -> {
                            try {
                                Files.deleteIfExists(path);
                            } catch (Exception ignored) {
                            }
                        });
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    void feedsRowsIntoCustomFeeder() {
        StructType schema = new StructType(new StructField[] {
                new StructField("id", DataTypes.StringType, false, Metadata.empty()),
                new StructField("json", DataTypes.StringType, false, Metadata.empty())
        });

        Dataset<Row> dataset = spark.createDataFrame(
                Arrays.asList(
                        RowFactory.create("id:ns:doc::1", "{\"a\":1}"),
                        RowFactory.create("id:ns:doc::2", "{\"b\":2}")
                ),
                schema
        );

        LongAccumulator received = spark.sparkContext().longAccumulator("received");
        FeederFactory factory = new SerializableFeederFactory(received);
        FeedOperationMapper<Row> mapper = new SerializableRowMapper();

        SparkFeedConnector.feed(dataset, factory, mapper);

        assertEquals(2, received.value());
    }

    @Test
    void feedsStreamingRowsIntoCustomFeeder() throws Exception {
        Dataset<Row> streamingDataset = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        LongAccumulator received = spark.sparkContext().longAccumulator("received-streaming");
        FeederFactory factory = new SerializableFeederFactory(received);
        FeedOperationMapper<Row> mapper = new SerializableRateRowMapper();

        StreamingQuery query = SparkFeedConnector.feedStreaming(streamingDataset, factory, mapper);

        long deadline = System.currentTimeMillis() + 5000;
        while (received.value() == 0 && System.currentTimeMillis() < deadline) {
            query.processAllAvailable();
            Thread.sleep(200);
        }
        query.stop();

        assertTrue(received.value() > 0);
    }

    private static final class RecordingFeeder implements Feeder {
        private final LongAccumulator received;

        private RecordingFeeder(LongAccumulator received) {
            this.received = received;
        }

        @Override
        public void enqueue(FeedOperation op) throws FeedException {
            received.add(1L);
        }

        @Override
        public void close() {
        }
    }

    private static final class SerializableFeederFactory implements FeederFactory, Serializable {
        private final LongAccumulator received;

        private SerializableFeederFactory(LongAccumulator received) {
            this.received = received;
        }

        @Override
        public Feeder create() {
            return new RecordingFeeder(received);
        }
    }

    private static final class SerializableRowMapper implements FeedOperationMapper<Row>, Serializable {
        @Override
        public FeedOperation map(Row row) {
            return new FeedOperation(
                    FeedOperation.Type.PUT,
                    row.getAs("id"),
                    row.getAs("json")
            );
        }
    }

    private static final class SerializableRateRowMapper implements FeedOperationMapper<Row>, Serializable {
        @Override
        public FeedOperation map(Row row) {
            Object value = row.getAs("value");
            return new FeedOperation(
                    FeedOperation.Type.PUT,
                    "id:ns:doc::" + value,
                    "{\"value\":" + value + "}"
            );
        }
    }
}
