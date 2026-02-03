package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.api.Feeder;
import ai.vespa.example.feed.core.api.FeederFactory;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import ai.vespa.example.feed.core.errors.MappingException;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;

import java.util.concurrent.TimeoutException;

public final class SparkFeedConnector {
    private SparkFeedConnector() {}

    public static void feed(Dataset<Row> dataset,
                            FeederFactory factory,
                            FeedOperationMapper<Row> mapper) {
        JavaRDD<Row> rdd = dataset.javaRDD();
        rdd.foreachPartition(rows -> {
            int partitionId = currentPartitionId();
            try (Feeder feeder = factory.create()) {
                while (rows.hasNext()) {
                    Row row = rows.next();
                    feeder.enqueue(mapper.map(row));
                }
            } catch (ConfigurationException | MappingException e) {
                throw new RuntimeException("Spark feeder configuration/mapping failed (partitionId="
                        + partitionId + ")", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Spark feeder interrupted (partitionId=" + partitionId + ")", e);
            } catch (Exception e) {
                throw new RuntimeException("Spark feeder failed (partitionId=" + partitionId + ")", e);
            }
        });
    }

    public static StreamingQuery feedStreaming(Dataset<Row> streamingDataset,
                                               FeederFactory factory,
                                               FeedOperationMapper<Row> mapper) {
        try {
            return streamingDataset.writeStream().foreachBatch((batch, batchId) -> {
                batch.javaRDD().foreachPartition(rows -> {
                    int partitionId = currentPartitionId();
                    try (Feeder feeder = factory.create()) {
                        while (rows.hasNext()) {
                            Row row = rows.next();
                            feeder.enqueue(mapper.map(row));
                        }
                    } catch (ConfigurationException | MappingException e) {
                        throw new RuntimeException("Spark feeder configuration/mapping failed (batchId="
                                + batchId + ", partitionId=" + partitionId + ")", e);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Spark feeder interrupted (batchId=" + batchId
                                + ", partitionId=" + partitionId + ")", e);
                    } catch (Exception e) {
                        throw new RuntimeException("Spark feeder failed (batchId=" + batchId
                                + ", partitionId=" + partitionId + ")", e);
                    }
                });
            }).start();
        } catch (TimeoutException e) {
            throw new RuntimeException("Spark streaming start timed out", e);
        }
    }

    private static int currentPartitionId() {
        TaskContext context = TaskContext.get();
        return context == null ? -1 : context.partitionId();
    }
}
