package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.errors.MappingException;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RowMappersTest {
    @Test
    void rowFeedOperationMapperMapsPut() throws Exception {
        Row row = row("id:ns:doc::1", "{\"a\":1}", "PUT");
        RowFeedOperationMapper mapper = new RowFeedOperationMapper("id", "json", "type", FeedOperation.Type.PUT);

        FeedOperation op = mapper.map(row);
        assertEquals(FeedOperation.Type.PUT, op.type());
        assertEquals("id:ns:doc::1", op.documentId());
        assertEquals("{\"a\":1}", op.payloadJson());
    }

    @Test
    void rowFeedOperationMapperMapsRemove() throws Exception {
        Row row = row("id:ns:doc::2", "{\"a\":1}", "REMOVE");
        RowFeedOperationMapper mapper = new RowFeedOperationMapper("id", "json", "type", FeedOperation.Type.PUT);

        FeedOperation op = mapper.map(row);
        assertEquals(FeedOperation.Type.REMOVE, op.type());
        assertEquals("id:ns:doc::2", op.documentId());
        assertNull(op.payloadJson());
    }

    @Test
    void rowFeedOperationMapperRequiresId() {
        Row row = row(null, "{}", "PUT");
        RowFeedOperationMapper mapper = new RowFeedOperationMapper("id", "json", "type", FeedOperation.Type.PUT);
        assertThrows(MappingException.class, () -> mapper.map(row));
    }

    @Test
    void rowIdPrefixMapperBuildsId() throws Exception {
        Row row = row("123", "{}", "PUT");
        RowIdPrefixFeedOperationMapper mapper = new RowIdPrefixFeedOperationMapper("id:ns:doc::", "id", "json");

        FeedOperation op = mapper.map(row);
        assertEquals("id:ns:doc::123", op.documentId());
    }

    @Test
    void rowVespaIdMapperBuildsId() throws Exception {
        Row row = row("123", "{}", "PUT");
        RowVespaIdFeedOperationMapper mapper = new RowVespaIdFeedOperationMapper("ns", "doc", "id", "json");

        FeedOperation op = mapper.map(row);
        assertEquals("id:ns:doc::123", op.documentId());
    }

    private static Row row(String id, String json, String type) {
        StructType schema = new StructType(new StructField[] {
                new StructField("id", DataTypes.StringType, true, Metadata.empty()),
                new StructField("json", DataTypes.StringType, true, Metadata.empty()),
                new StructField("type", DataTypes.StringType, true, Metadata.empty())
        });
        return new GenericRowWithSchema(new Object[] { id, json, type }, schema);
    }
}
