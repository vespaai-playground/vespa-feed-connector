package ai.vespa.example.feed.core.impl;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeAll;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.io.OutputStream;
import java.io.PrintStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalFileDeadLetterQueueTest {
    private static PrintStream originalErr;

    @BeforeAll
    static void suppressErr() {
        originalErr = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream()));
    }

    @Test
    void allowsFilenameOnlyPath() throws Exception {
        Path path = Paths.get("dlq.log");
        try {
            assertDoesNotThrow(() -> {
                try (LocalFileDeadLetterQueue ignored = new LocalFileDeadLetterQueue(path)) {
                    // No-op
                }
            });
        } finally {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void strictDlqThrowsOnWriteAfterClose() throws Exception {
        Path path = Paths.get("dlq-strict.log");
        LocalFileDeadLetterQueue dlq = new LocalFileDeadLetterQueue(path, true);
        dlq.close();

        try {
            assertThrows(RuntimeException.class, () -> dlq.write(null, "reason", null));
        } finally {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void bestEffortDlqDoesNotThrowOnWriteAfterClose() throws Exception {
        Path path = Paths.get("dlq-best-effort.log");
        LocalFileDeadLetterQueue dlq = new LocalFileDeadLetterQueue(path, false);
        dlq.close();

        try {
            assertDoesNotThrow(() -> dlq.write(null, "reason", null));
        } finally {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void sanitizesNewlinesInDetails() throws Exception {
        Path path = Paths.get("dlq-sanitize.log");
        try (LocalFileDeadLetterQueue dlq = new LocalFileDeadLetterQueue(path, true)) {
            RuntimeException error = new RuntimeException("boom\nline2\rline3");
            dlq.write(new ai.vespa.example.feed.core.api.FeedOperation(
                    ai.vespa.example.feed.core.api.FeedOperation.Type.PUT,
                    "id:ns:doc::1",
                    "{}"
            ), "bad\nreason\r", error);
        }

        try {
            String line = Files.readAllLines(path).get(0);
            assertDoesNotThrow(() -> {
                if (line.contains("\n") || line.contains("\r")) {
                    throw new AssertionError("line contains raw newline characters");
                }
            });
            assertTrue(line.contains("reason=bad reason "));
            assertTrue(line.contains("error=java.lang.RuntimeException: boom line2 line3"));
        } finally {
            Files.deleteIfExists(path);
        }
    }

    @Test
    void bufferedConstructorWritesEntriesOnClose() throws Exception {
        Path path = Paths.get("dlq-buffered.log");
        try (LocalFileDeadLetterQueue dlq = new LocalFileDeadLetterQueue(path, true, 3, 0)) {
            dlq.write(new ai.vespa.example.feed.core.api.FeedOperation(
                    ai.vespa.example.feed.core.api.FeedOperation.Type.PUT,
                    "id:ns:doc::1",
                    "{}"
            ), "r1", null);
            dlq.write(new ai.vespa.example.feed.core.api.FeedOperation(
                    ai.vespa.example.feed.core.api.FeedOperation.Type.PUT,
                    "id:ns:doc::2",
                    "{}"
            ), "r2", null);
        }

        try {
            assertTrue(Files.readAllLines(path).size() == 2);
        } finally {
            Files.deleteIfExists(path);
        }
    }
}
