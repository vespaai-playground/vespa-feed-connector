package ai.vespa.example.feed.impl.vespa;

import ai.vespa.example.feed.core.errors.ConditionNotMetFeedException;
import ai.vespa.example.feed.core.errors.FeedException;
import ai.vespa.feed.client.Result;

@FunctionalInterface
public interface ResultClassifier {
    /**
     * Return null to indicate success; otherwise return a FeedException to fail the operation.
     */
    FeedException toException(Result result);

    static ResultClassifier defaultClassifier() {
        return forConditionNotMet(ConditionNotMetPolicy.FAIL);
    }

    static ResultClassifier forConditionNotMet(ConditionNotMetPolicy policy) {
        return result -> {
            if (result.type() == Result.Type.success) {
                return null;
            }
            if (result.type() == Result.Type.conditionNotMet) {
                StringBuilder message = new StringBuilder("Feed result ").append(result.type());
                result.resultMessage().ifPresent(msg -> message.append(": ").append(msg));
                result.traceMessage().ifPresent(trace -> message.append(" [trace: ").append(trace).append("]"));

                if (policy == ConditionNotMetPolicy.IGNORE) {
                    return null;
                }
                if (policy == ConditionNotMetPolicy.LOG_ONLY) {
                    return new ConditionNotMetFeedException(message.toString(),
                            ConditionNotMetFeedException.Action.LOG_ONLY);
                }
                if (policy == ConditionNotMetPolicy.DLQ_AND_CONTINUE) {
                    return new ConditionNotMetFeedException(message.toString(),
                            ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE);
                }
                if (policy == ConditionNotMetPolicy.RETRY) {
                    return new ai.vespa.example.feed.core.errors.RetryableFeedException(message.toString());
                }
                return new ai.vespa.example.feed.core.errors.NonRetryableFeedException(message.toString());
            }
            StringBuilder message = new StringBuilder("Feed result ").append(result.type());
            result.resultMessage().ifPresent(msg -> message.append(": ").append(msg));
            result.traceMessage().ifPresent(trace -> message.append(" [trace: ").append(trace).append("]"));
            return new ai.vespa.example.feed.core.errors.NonRetryableFeedException(message.toString());
        };
    }
}
