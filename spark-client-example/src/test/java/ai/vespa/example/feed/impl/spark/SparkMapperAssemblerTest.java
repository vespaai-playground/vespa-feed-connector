package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SparkMapperAssemblerTest {
    @Test
    void usesVespaIdMapperWhenNamespaceAndDocTypeProvided() throws Exception {
        Properties props = baseProps();
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_NAMESPACE, "ns");
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_DOCUMENT_TYPE, "doc");

        FeedOperationMapper<Row> mapper = SparkMapperAssembler.buildRowMapper(props);
        assertTrue(mapper instanceof RowVespaIdFeedOperationMapper);
    }

    @Test
    void usesPrefixMapperWhenIdPrefixProvided() throws Exception {
        Properties props = baseProps();
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_ID_PREFIX, "id:ns:doc::");

        FeedOperationMapper<Row> mapper = SparkMapperAssembler.buildRowMapper(props);
        assertTrue(mapper instanceof RowIdPrefixFeedOperationMapper);
    }

    @Test
    void usesDefaultMapperOtherwise() throws Exception {
        FeedOperationMapper<Row> mapper = SparkMapperAssembler.buildRowMapper(baseProps());
        assertTrue(mapper instanceof RowFeedOperationMapper);
    }

    @Test
    void requiresIdAndJsonColumns() {
        Properties props = new Properties();
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_JSON_COLUMN, "json");

        assertThrows(ConfigurationException.class, () -> SparkMapperAssembler.buildRowMapper(props));
    }

    private static Properties baseProps() {
        Properties props = new Properties();
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_ID_COLUMN, "id");
        props.setProperty(SparkFeedConnectorConfigKeys.MAPPER_JSON_COLUMN, "json");
        return props;
    }
}
