package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedOperation;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class NoopDeadLetterQueueTest {
    @Test
    void writeAndCloseAreNoops() {
        NoopDeadLetterQueue dlq = new NoopDeadLetterQueue();
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::1", "{}");
        assertDoesNotThrow(() -> dlq.write(op, "reason", new RuntimeException("boom")));
        assertDoesNotThrow(dlq::close);
    }
}
