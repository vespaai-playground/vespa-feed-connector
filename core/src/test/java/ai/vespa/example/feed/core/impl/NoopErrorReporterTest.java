package ai.vespa.example.feed.core.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class NoopErrorReporterTest {
    @Test
    void noopErrorReporterDoesNotThrow() {
        NoopErrorReporter reporter = new NoopErrorReporter();
        assertDoesNotThrow(() -> reporter.report("boom", new RuntimeException("x")));
        assertDoesNotThrow(() -> reporter.report("ok", null));
    }
}
