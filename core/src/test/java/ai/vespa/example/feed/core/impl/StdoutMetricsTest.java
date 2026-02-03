package ai.vespa.example.feed.core.impl;

import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class StdoutMetricsTest {
    @Test
    void stdoutMetricsDoesNotThrow() {
        StdoutMetrics metrics = new StdoutMetrics();
        PrintStream original = System.out;
        System.setOut(new PrintStream(OutputStream.nullOutputStream()));
        try {
            assertDoesNotThrow(() -> {
                metrics.inc("a");
                metrics.add("b", 2);
                metrics.gauge("c", 3);
                metrics.time("d", 4);
                metrics.add("e", 5, Map.of("k", "v"));
                metrics.gauge("f", 6, Map.of("k2", "v2"));
                metrics.time("g", 7, Map.of("k3", "v3"));
            });
        } finally {
            System.setOut(original);
        }
    }
}
