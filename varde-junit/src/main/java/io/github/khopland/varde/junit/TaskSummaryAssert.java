package io.github.khopland.varde.junit;

import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

import io.github.khopland.varde.VardeAdmin;

import org.assertj.core.api.AbstractAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a standalone {@link VardeAdmin.TaskSummary}.
 */
public final class TaskSummaryAssert extends AbstractAssert<TaskSummaryAssert, VardeAdmin.TaskSummary> {

    TaskSummaryAssert(VardeAdmin.@Nullable TaskSummary actual) {
        super(actual, TaskSummaryAssert.class);
    }

    private VardeAdmin.TaskSummary task() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    public TaskSummaryAssert succeeded() {
        return hasState("succeeded");
    }

    public TaskSummaryAssert succeededWithDetail(String expectedDetail) {
        Objects.requireNonNull(expectedDetail, "expectedDetail");
        succeeded();
        VardeAdmin.TaskSummary t = task();
        if (!expectedDetail.equals(t.detail())) {
            failWithMessage("Expected task '%s' on '%s' to succeed with detail '%s', but was '%s'",
                t.identifier(), t.topic(), expectedDetail, t.detail());
        }
        return this;
    }

    public TaskSummaryAssert deadLettered() {
        return hasState("dead_letter");
    }

    public TaskSummaryAssert filtered() {
        return hasState("filtered");
    }

    public TaskSummaryAssert filteredWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        filtered();
        VardeAdmin.TaskSummary t = task();
        if (!expectedReason.equals(t.lastError())) {
            failWithMessage("Expected task '%s' on '%s' to be filtered with reason '%s', but was '%s'",
                t.identifier(), t.topic(), expectedReason, t.lastError());
        }
        return this;
    }

    public TaskSummaryAssert suspended() {
        return hasState("suspended");
    }

    public TaskSummaryAssert suspendedWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        suspended();
        VardeAdmin.TaskSummary t = task();
        if (!expectedReason.equals(t.lastError())) {
            failWithMessage("Expected task '%s' on '%s' to be suspended with reason '%s', but was '%s'",
                t.identifier(), t.topic(), expectedReason, t.lastError());
        }
        return this;
    }

    public TaskSummaryAssert cancelled() {
        return hasState("cancelled");
    }

    public TaskSummaryAssert expired() {
        return hasState("expired");
    }

    public TaskSummaryAssert discarded() {
        return hasState("discarded");
    }

    public TaskSummaryAssert discardedWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        discarded();
        VardeAdmin.TaskSummary t = task();
        if (!expectedReason.equals(t.discardReason())) {
            failWithMessage("Expected task '%s' on '%s' to be discarded with reason '%s', but was '%s'",
                t.identifier(), t.topic(), expectedReason, t.discardReason());
        }
        return this;
    }

    public TaskSummaryAssert isReady() {
        return hasState("ready");
    }

    public TaskSummaryAssert isActive() {
        return hasState("active");
    }

    public TaskSummaryAssert isScheduled() {
        return hasState("scheduled");
    }

    private TaskSummaryAssert hasState(String expectedState) {
        VardeAdmin.TaskSummary t = task();
        if (!expectedState.equals(t.state())) {
            failWithMessage("Expected task '%s' on '%s' to be <%s>, but was <%s> (claims=%d, failures=%d, lastError=%s)",
                t.identifier(), t.topic(), expectedState, t.state(), t.claims(), t.failures(), t.lastError());
        }
        return this;
    }

    public TaskSummaryAssert withError(Class<? extends Throwable> exceptionType) {
        Objects.requireNonNull(exceptionType, "exceptionType");
        VardeAdmin.TaskSummary t = task();
        if (!TaskAssert.matchesExceptionType(t.lastError(), exceptionType)) {
            failWithMessage("Expected task '%s' on '%s' to have error of type <%s>, but lastError was <%s>",
                t.identifier(), t.topic(), exceptionType.getName(), t.lastError());
        }
        return this;
    }

    public TaskSummaryAssert withError(Class<? extends Throwable> exceptionType, String messageSubstring) {
        Objects.requireNonNull(messageSubstring, "messageSubstring");
        withError(exceptionType);
        return withErrorContaining(messageSubstring);
    }

    public TaskSummaryAssert withErrorContaining(String substring) {
        Objects.requireNonNull(substring, "substring");
        VardeAdmin.TaskSummary t = task();
        String err = t.lastError();
        if (err == null || !err.contains(substring)) {
            failWithMessage("Expected task '%s' on '%s' to have error containing <%s>, but lastError was <%s>",
                t.identifier(), t.topic(), substring, err);
        }
        return this;
    }

    public TaskSummaryAssert withErrorMatching(Predicate<String> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        VardeAdmin.TaskSummary t = task();
        String err = t.lastError();
        if (err == null || !predicate.test(err)) {
            failWithMessage("Expected task '%s' on '%s' to have error matching predicate, but lastError was <%s>",
                t.identifier(), t.topic(), err);
        }
        return this;
    }

    public TaskSummaryAssert withFailures(int expectedFailures) {
        VardeAdmin.TaskSummary t = task();
        if (t.failures() != expectedFailures) {
            failWithMessage("Expected task '%s' on '%s' to have %d failure(s), but had %d",
                t.identifier(), t.topic(), expectedFailures, t.failures());
        }
        return this;
    }

    public TaskSummaryAssert withNoFailures() {
        return withFailures(0);
    }

    public TaskSummaryAssert withClaims(int expectedClaims) {
        VardeAdmin.TaskSummary t = task();
        if (t.claims() != expectedClaims) {
            failWithMessage("Expected task '%s' on '%s' to have %d claim(s), but had %d",
                t.identifier(), t.topic(), expectedClaims, t.claims());
        }
        return this;
    }

    public TaskSummaryAssert withHeader(String key, String expectedValue) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(expectedValue, "expectedValue");
        VardeAdmin.TaskSummary t = task();
        String actualValue = t.headers().get(key);
        if (!expectedValue.equals(actualValue)) {
            failWithMessage("Expected task '%s' on '%s' to have header '%s'='%s', but was '%s'",
                t.identifier(), t.topic(), key, expectedValue, actualValue);
        }
        return this;
    }

    public TaskSummaryAssert withHeaders(Map<String, String> expectedHeaders) {
        Objects.requireNonNull(expectedHeaders, "expectedHeaders");
        VardeAdmin.TaskSummary t = task();
        for (Map.Entry<String, String> entry : expectedHeaders.entrySet()) {
            if (!entry.getValue().equals(t.headers().get(entry.getKey()))) {
                failWithMessage("Expected task '%s' on '%s' to contain headers %s, but actual headers were %s",
                    t.identifier(), t.topic(), expectedHeaders, t.headers());
            }
        }
        return this;
    }
}
