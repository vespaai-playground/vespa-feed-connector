package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.Metrics;

public class NoopMetrics implements Metrics {
    @Override public void inc(String name) {}
    @Override public void add(String name, long value) {}
    @Override public void gauge(String name, long value) {}
}
