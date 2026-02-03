package ai.vespa.example.feed.core.api;

public interface Clock {
    long nowMillis();
    void sleepMillis(long ms) throws InterruptedException;
}
