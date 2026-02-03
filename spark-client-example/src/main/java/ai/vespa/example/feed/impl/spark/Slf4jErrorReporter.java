package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.ErrorReporter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Slf4jErrorReporter implements ErrorReporter {
    private final Logger logger;

    public Slf4jErrorReporter() {
        this(LoggerFactory.getLogger(Slf4jErrorReporter.class));
    }

    public Slf4jErrorReporter(Logger logger) {
        this.logger = logger;
    }

    @Override
    public void report(String message, Throwable error) {
        if (error == null) {
            logger.error("{}", message);
        } else {
            logger.error(message, error);
        }
    }
}
