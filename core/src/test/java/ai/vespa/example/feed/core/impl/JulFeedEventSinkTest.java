package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedEvent;
import ai.vespa.example.feed.core.api.FeedOperation;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JulFeedEventSinkTest {
    @Test
    void emitsStructuredMessageToJul() {
        Logger logger = Logger.getLogger("ai.vespa.feed");
        AtomicReference<LogRecord> recordRef = new AtomicReference<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                recordRef.set(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };

        Logger root = logger;
        root.addHandler(handler);
        root.setUseParentHandlers(false);
        root.setLevel(Level.ALL);

        try {
            FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::1", "{}");
            FeedEvent event = new FeedEvent(
                    FeedEvent.Level.WARN,
                    "test_event",
                    op,
                    "something happened",
                    new RuntimeException("boom"),
                    123L,
                    Map.of("k", "v")
            );

            new JulFeedEventSink().emit(event);

            LogRecord record = recordRef.get();
            assertNotNull(record);
            assertEquals(Level.WARNING, record.getLevel());
            assertTrue(record.getMessage().contains("test_event"));
            assertTrue(record.getMessage().contains("op=PUT"));
            assertTrue(record.getMessage().contains("id=id:ns:doc::1"));
            assertTrue(record.getMessage().contains("attrs={k=v}"));
            assertTrue(record.getMessage().contains("msg=something happened"));
            assertNotNull(record.getThrown());
        } finally {
            root.removeHandler(handler);
            root.setUseParentHandlers(true);
        }
    }
}
