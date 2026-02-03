package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.errors.MappingException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FunctionFeedOperationMapperTest {
    @Test
    void mapsPutOperation() throws Exception {
        FunctionFeedOperationMapper<String> mapper = new FunctionFeedOperationMapper<>(
                msg -> FeedOperation.Type.PUT,
                msg -> "id:ns:doc::" + msg,
                msg -> "{\"id\":\"" + msg + "\"}"
        );

        FeedOperation op = mapper.map("1");
        assertEquals(FeedOperation.Type.PUT, op.type());
        assertEquals("id:ns:doc::1", op.documentId());
        assertEquals("{\"id\":\"1\"}", op.payloadJson());
    }

    @Test
    void removeOperationSkipsJson() throws Exception {
        FunctionFeedOperationMapper<String> mapper = new FunctionFeedOperationMapper<>(
                msg -> FeedOperation.Type.REMOVE,
                msg -> "id:ns:doc::" + msg,
                msg -> null
        );

        FeedOperation op = mapper.map("2");
        assertEquals(FeedOperation.Type.REMOVE, op.type());
        assertEquals("id:ns:doc::2", op.documentId());
        assertNull(op.payloadJson());
    }

    @Test
    void missingIdFails() {
        FunctionFeedOperationMapper<String> mapper = new FunctionFeedOperationMapper<>(
                msg -> FeedOperation.Type.PUT,
                msg -> " ",
                msg -> "{}"
        );

        assertThrows(MappingException.class, () -> mapper.map("x"));
    }
}
