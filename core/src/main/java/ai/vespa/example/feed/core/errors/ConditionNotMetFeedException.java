package ai.vespa.example.feed.core.errors;

public class ConditionNotMetFeedException extends FeedException {
    public enum Action {
        LOG_ONLY,
        DLQ_AND_CONTINUE
    }

    private final Action action;

    public ConditionNotMetFeedException(String message, Action action) {
        super(message);
        this.action = action;
    }

    public Action action() {
        return action;
    }
}
