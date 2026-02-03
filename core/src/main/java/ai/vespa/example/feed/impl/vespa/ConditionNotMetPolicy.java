package ai.vespa.example.feed.impl.vespa;

public enum ConditionNotMetPolicy {
    FAIL,
    IGNORE,
    RETRY,
    LOG_ONLY,
    DLQ_AND_CONTINUE
}
