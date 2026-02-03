package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public final class Slf4jMetrics implements Metrics {
    private final Logger logger;

    public Slf4jMetrics() {
        this(LoggerFactory.getLogger(Slf4jMetrics.class));
    }

    public Slf4jMetrics(Logger logger) {
        this.logger = logger;
    }

    @Override
    public void inc(String name) {
        add(name, 1);
    }

    @Override
    public void add(String name, long value) {
        logger.info("metric={} value={} kind=count", name, value);
    }

    @Override
    public void gauge(String name, long value) {
        logger.info("metric={} value={} kind=gauge", name, value);
    }

    @Override
    public void add(String name, long value, Map<String, String> tags) {
        logger.info("metric={} value={} kind=count tags={}", name, value, tags);
    }

    @Override
    public void gauge(String name, long value, Map<String, String> tags) {
        logger.info("metric={} value={} kind=gauge tags={}", name, value, tags);
    }

    @Override
    public void time(String name, long millis) {
        logger.info("metric={} value={} kind=time_ms", name, millis);
    }

    @Override
    public void time(String name, long millis, Map<String, String> tags) {
        logger.info("metric={} value={} kind=time_ms tags={}", name, millis, tags);
    }
}
