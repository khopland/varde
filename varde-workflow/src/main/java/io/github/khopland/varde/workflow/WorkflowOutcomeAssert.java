package io.github.khopland.varde.workflow;

import java.util.Objects;
import java.util.function.Consumer;

import org.assertj.core.api.AbstractAssert;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a terminal {@link RunOutcome}.
 *
 * @param <O> workflow output type
 */
@Experimental
public final class WorkflowOutcomeAssert<O> extends AbstractAssert<WorkflowOutcomeAssert<O>, RunOutcome<O>> {

    WorkflowOutcomeAssert(@Nullable RunOutcome<O> actual) {
        super(actual, WorkflowOutcomeAssert.class);
    }

    private RunOutcome<O> outcome() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    public WorkflowOutcomeAssert<O> completed() {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Completed<O>)) {
            failWithMessage("Expected RunOutcome.Completed, but was %s", o);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> completedWith(@Nullable O expectedOutput) {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Completed<O>(var output))) {
            failWithMessage("Expected RunOutcome.Completed(<%s>), but was %s", expectedOutput, o);
            return this;
        }
        if (!Objects.equals(expectedOutput, output)) {
            failWithMessage("Expected RunOutcome.Completed(<%s>), but completed with <%s>", expectedOutput, output);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> completedSatisfying(Consumer<@Nullable O> outputChecks) {
        Objects.requireNonNull(outputChecks, "outputChecks");
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Completed<O>(var output))) {
            failWithMessage("Expected RunOutcome.Completed, but was %s", o);
            return this;
        }
        outputChecks.accept(output);
        return this;
    }

    public WorkflowOutcomeAssert<O> failed() {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Failed<O>)) {
            failWithMessage("Expected RunOutcome.Failed, but was %s", o);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> failedWith(Class<? extends Throwable> errorType) {
        Objects.requireNonNull(errorType, "errorType");
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Failed<O>(var error))) {
            failWithMessage("Expected RunOutcome.Failed with <%s>, but was %s", errorType.getName(), o);
            return this;
        }
        if (!WorkflowDiagnostics.matchesErrorType(error, errorType)) {
            failWithMessage("Expected RunOutcome.Failed with <%s>, but failed with <%s: %s>",
                errorType.getName(), error.type(), error.message());
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> failedWith(Class<? extends Throwable> errorType, String messageContains) {
        Objects.requireNonNull(messageContains, "messageContains");
        failedWith(errorType);
        return failedWithMessageContaining(messageContains);
    }

    public WorkflowOutcomeAssert<O> failedWithMessageContaining(String substring) {
        Objects.requireNonNull(substring, "substring");
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Failed<O>(var error))) {
            failWithMessage("Expected RunOutcome.Failed with message containing '%s', but was %s", substring, o);
            return this;
        }
        String msg = error.message();
        if (msg == null || !msg.contains(substring)) {
            failWithMessage("Expected RunOutcome.Failed message to contain '%s', but was '%s'", substring, msg);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> cancelled() {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Cancelled<O>)) {
            failWithMessage("Expected RunOutcome.Cancelled, but was %s", o);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> cancelledWithReason(@Nullable String expectedReason) {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Cancelled<O>(var reason))) {
            failWithMessage("Expected RunOutcome.Cancelled('%s'), but was %s", expectedReason, o);
            return this;
        }
        if (!Objects.equals(expectedReason, reason)) {
            failWithMessage("Expected RunOutcome.Cancelled('%s'), but reason was '%s'", expectedReason, reason);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> terminated() {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Terminated<O>)) {
            failWithMessage("Expected RunOutcome.Terminated, but was %s", o);
        }
        return this;
    }

    public WorkflowOutcomeAssert<O> terminatedWithReason(@Nullable String expectedReason) {
        RunOutcome<O> o = outcome();
        if (!(o instanceof RunOutcome.Terminated<O>(var reason))) {
            failWithMessage("Expected RunOutcome.Terminated('%s'), but was %s", expectedReason, o);
            return this;
        }
        if (!Objects.equals(expectedReason, reason)) {
            failWithMessage("Expected RunOutcome.Terminated('%s'), but reason was '%s'", expectedReason, reason);
        }
        return this;
    }
}
