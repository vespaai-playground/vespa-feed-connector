package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.Clock;

public class SystemClock implements Clock {
    @Override public long nowMillis() { return System.currentTimeMillis(); }
    @Override public void sleepMillis(long ms) throws InterruptedException { Thread.sleep(ms); }
}
