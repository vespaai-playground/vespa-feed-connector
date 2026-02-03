package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.Metrics;

import java.util.Map;

public final class StdoutMetrics implements Metrics {
    @Override
    public void inc(String name) {
        log(name, 1, null, "count");
    }

    @Override
    public void add(String name, long value) {
        log(name, value, null, "count");
    }

    @Override
    public void gauge(String name, long value) {
        log(name, value, null, "gauge");
    }

    @Override
    public void add(String name, long value, Map<String, String> tags) {
        log(name, value, tags, "count");
    }

    @Override
    public void gauge(String name, long value, Map<String, String> tags) {
        log(name, value, tags, "gauge");
    }

    @Override
    public void time(String name, long millis) {
        log(name, millis, null, "time_ms");
    }

    @Override
    public void time(String name, long millis, Map<String, String> tags) {
        log(name, millis, tags, "time_ms");
    }

    private void log(String name, long value, Map<String, String> tags, String kind) {
        if (tags == null || tags.isEmpty()) {
            System.out.println("metric=" + name + " value=" + value + " kind=" + kind);
        } else {
            System.out.println("metric=" + name + " value=" + value + " kind=" + kind + " tags=" + tags);
        }
    }
}
