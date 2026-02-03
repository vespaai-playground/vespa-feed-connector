package ai.vespa.example.feed.impl.vespa;

import ai.vespa.example.feed.core.errors.ConditionNotMetFeedException;
import ai.vespa.example.feed.core.errors.NonRetryableFeedException;
import ai.vespa.example.feed.core.errors.RetryableFeedException;
import ai.vespa.example.feed.impl.vespa.ConditionNotMetPolicy;
import ai.vespa.feed.client.Result;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;

class ResultClassifierTest {
    @Test
    void defaultClassifierTreatsNonSuccessAsFailure() {
        Result result = mockResult(Result.Type.conditionNotMet, "not met", null);

        ResultClassifier classifier = ResultClassifier.defaultClassifier();
        assertTrue(classifier.toException(result) instanceof NonRetryableFeedException);
    }

    @Test
    void conditionNotMetPolicyIgnoreTreatsAsSuccess() {
        Result result = mockResult(Result.Type.conditionNotMet, "ignored", null);
        ResultClassifier classifier = ResultClassifier.forConditionNotMet(ConditionNotMetPolicy.IGNORE);

        assertNull(classifier.toException(result));
    }

    @Test
    void conditionNotMetPolicyLogOnlyReturnsAction() {
        Result result = mockResult(Result.Type.conditionNotMet, "log", "trace");
        ResultClassifier classifier = ResultClassifier.forConditionNotMet(ConditionNotMetPolicy.LOG_ONLY);

        assertTrue(classifier.toException(result) instanceof ConditionNotMetFeedException);
        ConditionNotMetFeedException ex = (ConditionNotMetFeedException) classifier.toException(result);
        assertTrue(ex.getMessage().contains("log"));
        assertTrue(ex.getMessage().contains("trace"));
        assertTrue(ex.action() == ConditionNotMetFeedException.Action.LOG_ONLY);
    }

    @Test
    void conditionNotMetPolicyDlqReturnsAction() {
        Result result = mockResult(Result.Type.conditionNotMet, null, null);
        ResultClassifier classifier = ResultClassifier.forConditionNotMet(ConditionNotMetPolicy.DLQ_AND_CONTINUE);

        assertTrue(classifier.toException(result) instanceof ConditionNotMetFeedException);
        ConditionNotMetFeedException ex = (ConditionNotMetFeedException) classifier.toException(result);
        assertTrue(ex.action() == ConditionNotMetFeedException.Action.DLQ_AND_CONTINUE);
    }

    @Test
    void conditionNotMetPolicyRetryReturnsRetryable() {
        Result result = mockResult(Result.Type.conditionNotMet, "retry", null);
        ResultClassifier classifier = ResultClassifier.forConditionNotMet(ConditionNotMetPolicy.RETRY);

        assertTrue(classifier.toException(result) instanceof RetryableFeedException);
    }

    @Test
    void successReturnsNull() {
        Result result = mockResult(Result.Type.success, null, null);
        ResultClassifier classifier = ResultClassifier.defaultClassifier();

        assertNull(classifier.toException(result));
    }

    private static Result mockResult(Result.Type type, String message, String trace) {
        Result result = Mockito.mock(Result.class);
        Mockito.when(result.type()).thenReturn(type);
        Mockito.when(result.resultMessage()).thenReturn(Optional.ofNullable(message));
        Mockito.when(result.traceMessage()).thenReturn(Optional.ofNullable(trace));
        return result;
    }
}
