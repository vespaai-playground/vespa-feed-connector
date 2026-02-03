package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.api.Feeder;
import ai.vespa.example.feed.core.api.FeederFactory;
import ai.vespa.example.feed.core.errors.FeedException;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.*;
import org.apache.spark.util.LongAccumulator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ClientExampleE2EIT {
    private static SparkSession spark;
    private static Path checkpointDir;

    @BeforeAll
    static void startSpark() {
        try {
            checkpointDir = Files.createTempDirectory("spark-client-example-checkpoint");
        } catch (Exception e) {
            throw new RuntimeException("Failed to create checkpoint directory", e);
        }
        spark = SparkSession.builder()
                .appName("spark-client-example-e2e")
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
    void endToEndWithPropertiesAndLocalSink() throws Exception {
        StructType schema = new StructType(new StructField[] {
                new StructField("id", DataTypes.StringType, false, Metadata.empty()),
                new StructField("json", DataTypes.StringType, false, Metadata.empty()),
                new StructField("type", DataTypes.StringType, false, Metadata.empty())
        });

        Dataset<Row> dataset = spark.createDataFrame(
                Arrays.asList(
                        RowFactory.create("id:ns:doc::1", "{\"a\":1}", "PUT"),
                        RowFactory.create("id:ns:doc::2", "{\"b\":2}", "PUT")
                ),
                schema
        );

        Properties props = new Properties();
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_ID_COLUMN, "id");
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_JSON_COLUMN, "json");
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_TYPE_COLUMN, "type");

        FeedOperationMapper<Row> mapper = SparkMapperAssembler.buildRowMapper(props);

        LongAccumulator received = spark.sparkContext().longAccumulator("spark-client-example-received");
        FeederFactory factory = new SerializableFeederFactory(received);

        SparkFeedConnector.feed(dataset, factory, mapper);

        assertEquals(2, received.value());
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
}
