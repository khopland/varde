package io.github.khopland.varde.workflow;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import io.github.khopland.varde.extension.SpecResolver;

import org.assertj.core.api.AbstractAssert;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a persisted workflow {@link RunHandle}.
 *
 * @param <O> workflow output type
 */
@Experimental
public final class WorkflowRunAssert<O> extends AbstractAssert<WorkflowRunAssert<O>, RunHandle<O>> {

    WorkflowRunAssert(@Nullable RunHandle<O> actual) {
        super(actual, WorkflowRunAssert.class);
    }

    private RunHandle<O> handle() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    private WorkflowAdmin.RunDetails details() {
        RunHandle<O> h = handle();
        Optional<WorkflowAdmin.RunDetails> found = WorkflowAdmin.details(h.operations().store(), h.id());
        if (found.isEmpty()) {
            failWithMessage("Expected workflow run %s to exist, but it was not found in the database.", h);
        }
        return found.orElseThrow();
    }

    private String diagnostics() {
        return WorkflowDiagnostics.format(handle());
    }

    // ---- status ----

    public WorkflowRunAssert<O> isRunning() {
        return hasStatus(RunStatus.RUNNING);
    }

    public WorkflowRunAssert<O> isWaiting() {
        return hasStatus(RunStatus.WAITING);
    }

    public WorkflowRunAssert<O> isCompensating() {
        return hasStatus(RunStatus.COMPENSATING);
    }

    public WorkflowRunAssert<O> isStuck() {
        return hasStatus(RunStatus.STUCK);
    }

    public WorkflowRunAssert<O> isCompensationFailed() {
        return hasStatus(RunStatus.COMPENSATION_FAILED);
    }

    private WorkflowRunAssert<O> hasStatus(RunStatus expected) {
        RunHandle<O> h = handle();
        RunStatus status = h.status();
        if (status != expected) {
            failWithMessage("Expected workflow run %s to have status <%s>, but was <%s>.%s",
                h, expected, status, diagnostics());
        }
        return this;
    }

    // ---- terminal outcomes ----

    public WorkflowRunAssert<O> completed() {
        hasStatus(RunStatus.COMPLETED);
        return this;
    }

    public WorkflowRunAssert<O> completedWith(@Nullable O expectedOutput) {
        RunHandle<O> h = handle();
        Optional<RunOutcome<O>> outcome = h.outcome();
        if (outcome.isEmpty() || !(outcome.get() instanceof RunOutcome.Completed<O>(var output))) {
            failWithMessage("Expected workflow run %s to complete with <%s>, but status was <%s>.%s",
                h, expectedOutput, h.status(), diagnostics());
            return this;
        }
        if (!Objects.equals(expectedOutput, output)) {
            failWithMessage("Expected workflow run %s to complete with output <%s>, but completed with <%s>.%s",
                h, expectedOutput, output, diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> completedSatisfying(Consumer<@Nullable O> outputChecks) {
        Objects.requireNonNull(outputChecks, "outputChecks");
        RunHandle<O> h = handle();
        Optional<RunOutcome<O>> outcome = h.outcome();
        if (outcome.isEmpty() || !(outcome.get() instanceof RunOutcome.Completed<O>(var output))) {
            failWithMessage("Expected workflow run %s to complete, but status was <%s>.%s",
                h, h.status(), diagnostics());
            return this;
        }
        outputChecks.accept(output);
        return this;
    }

    public WorkflowRunAssert<O> failed() {
        return hasStatus(RunStatus.FAILED);
    }

    public WorkflowRunAssert<O> failedWith(Class<? extends Throwable> errorType) {
        Objects.requireNonNull(errorType, "errorType");
        RunHandle<O> h = handle();
        Optional<RunOutcome<O>> outcome = h.outcome();
        if (outcome.isEmpty() || !(outcome.get() instanceof RunOutcome.Failed<O>(var error))) {
            failWithMessage("Expected workflow run %s to fail with <%s>, but status was <%s>.%s",
                h, errorType.getName(), h.status(), diagnostics());
            return this;
        }
        if (!WorkflowDiagnostics.matchesErrorType(error, errorType)) {
            failWithMessage("Expected workflow run %s to fail with <%s>, but failed with <%s: %s>.%s",
                h, errorType.getName(), error.type(), error.message(), diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> failedWith(Class<? extends Throwable> errorType, String messageContains) {
        Objects.requireNonNull(messageContains, "messageContains");
        failedWith(errorType);
        return failedWithMessageContaining(messageContains);
    }

    public WorkflowRunAssert<O> failedWithMessageContaining(String substring) {
        Objects.requireNonNull(substring, "substring");
        RunHandle<O> h = handle();
        Optional<RunOutcome<O>> outcome = h.outcome();
        if (outcome.isEmpty() || !(outcome.get() instanceof RunOutcome.Failed<O>(var error))) {
            failWithMessage("Expected workflow run %s to fail with message containing '%s', but status was <%s>.%s",
                h, substring, h.status(), diagnostics());
            return this;
        }
        String msg = error.message();
        if (msg == null || !msg.contains(substring)) {
            failWithMessage("Expected workflow run %s failure message to contain '%s', but was '%s'.%s",
                h, substring, msg, diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> cancelled() {
        return hasStatus(RunStatus.CANCELLED);
    }

    public WorkflowRunAssert<O> cancelledWithReason(@Nullable String expectedReason) {
        RunHandle<O> h = handle();
        Optional<RunOutcome<O>> outcome = h.outcome();
        if (outcome.isEmpty() || !(outcome.get() instanceof RunOutcome.Cancelled<O>(var reason))) {
            failWithMessage("Expected workflow run %s to be cancelled with reason '%s', but status was <%s>.%s",
                h, expectedReason, h.status(), diagnostics());
            return this;
        }
        if (!Objects.equals(expectedReason, reason)) {
            failWithMessage("Expected workflow run %s to be cancelled with reason '%s', but reason was '%s'.%s",
                h, expectedReason, reason, diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> terminated() {
        return hasStatus(RunStatus.TERMINATED);
    }

    public WorkflowRunAssert<O> terminatedWithReason(@Nullable String expectedReason) {
        RunHandle<O> h = handle();
        Optional<RunOutcome<O>> outcome = h.outcome();
        if (outcome.isEmpty() || !(outcome.get() instanceof RunOutcome.Terminated<O>(var reason))) {
            failWithMessage("Expected workflow run %s to be terminated with reason '%s', but status was <%s>.%s",
                h, expectedReason, h.status(), diagnostics());
            return this;
        }
        if (!Objects.equals(expectedReason, reason)) {
            failWithMessage("Expected workflow run %s to be terminated with reason '%s', but reason was '%s'.%s",
                h, expectedReason, reason, diagnostics());
        }
        return this;
    }

    // ---- signal waiting & reception ----

    /** Asserts that the run is {@link RunStatus#WAITING} and actively awaiting a signal of {@code signalType}. */
    public WorkflowRunAssert<O> isWaitingFor(Class<?> signalType) {
        Objects.requireNonNull(signalType, "signalType");
        isWaiting();
        String expectedSignal = SpecResolver.resolveName(signalType);
        Set<String> awaited = WorkflowDiagnostics.awaitedSignals(handle());
        if (!awaited.contains(expectedSignal)) {
            failWithMessage("Expected workflow run %s to be waiting for signal '%s', but awaited signals were %s.%s",
                handle(), expectedSignal, awaited, diagnostics());
        }
        return this;
    }

    /** Asserts that the run is {@link RunStatus#WAITING} and actively awaiting at least one of {@code signalTypes}. */
    public WorkflowRunAssert<O> isWaitingForAnyOf(Class<?>... signalTypes) {
        Objects.requireNonNull(signalTypes, "signalTypes");
        isWaiting();
        Set<String> awaited = WorkflowDiagnostics.awaitedSignals(handle());
        List<String> expectedNames = new ArrayList<>(signalTypes.length);
        boolean matched = false;
        for (Class<?> signalType : signalTypes) {
            String name = SpecResolver.resolveName(Objects.requireNonNull(signalType, "signalType"));
            expectedNames.add(name);
            if (awaited.contains(name)) {
                matched = true;
            }
        }
        if (!matched) {
            failWithMessage("Expected workflow run %s to be waiting for any of %s, but awaited signals were %s.%s",
                handle(), expectedNames, awaited, diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> hasSignalCount(int expectedCount) {
        List<WorkflowAdmin.SignalInfo> signals = details().signals();
        if (signals.size() != expectedCount) {
            failWithMessage("Expected workflow run %s to have received %d signal(s), but received %d.%s",
                handle(), expectedCount, signals.size(), diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> receivedSignals(String... expectedDedupKeys) {
        Objects.requireNonNull(expectedDedupKeys, "expectedDedupKeys");
        List<String> actualKeys = details().signals().stream()
            .map(WorkflowAdmin.SignalInfo::dedupKey)
            .filter(Objects::nonNull)
            .toList();
        List<String> expected = List.of(expectedDedupKeys);
        if (!actualKeys.equals(expected)) {
            failWithMessage("Expected workflow run %s to have received signal dedupKeys %s, but got %s.%s",
                handle(), expected, actualKeys, diagnostics());
        }
        return this;
    }

    // ---- journal & compensation ----

    /**
     * Asserts that the run executed exactly these steps (with {@link StepStatus#OK}), in order.
     * Matches against either step name or full step path.
     */
    public WorkflowRunAssert<O> executedSteps(String... expectedSteps) {
        Objects.requireNonNull(expectedSteps, "expectedSteps");
        List<WorkflowAdmin.JournalEntry> okSteps = executedStepEntries();
        if (!matchesSequence(okSteps, expectedSteps)) {
            List<String> actualNames = okSteps.stream().map(WorkflowAdmin.JournalEntry::name).toList();
            failWithMessage("Expected workflow run %s to have executed steps %s, but executed %s.%s",
                handle(), List.of(expectedSteps), actualNames, diagnostics());
        }
        return this;
    }

    /** Asserts that every listed step name or path was executed with {@link StepStatus#OK}. */
    public WorkflowRunAssert<O> executedStepsContaining(String... expectedSteps) {
        Objects.requireNonNull(expectedSteps, "expectedSteps");
        List<WorkflowAdmin.JournalEntry> okSteps = executedStepEntries();
        for (String expected : expectedSteps) {
            boolean found = okSteps.stream().anyMatch(e -> expected.equals(e.name()) || expected.equals(e.stepPath()));
            if (!found) {
                List<String> actualNames = okSteps.stream().map(WorkflowAdmin.JournalEntry::name).toList();
                failWithMessage("Expected workflow run %s to have executed step '%s', but executed %s.%s",
                    handle(), expected, actualNames, diagnostics());
            }
        }
        return this;
    }

    /** Asserts that these steps were skipped ({@link StepStatus#SKIPPED}), in order. */
    public WorkflowRunAssert<O> skippedSteps(String... expectedSteps) {
        Objects.requireNonNull(expectedSteps, "expectedSteps");
        List<WorkflowAdmin.JournalEntry> skipped = details().journal().stream()
            .filter(e -> e.status() == StepStatus.SKIPPED && isStepKind(e.kind()))
            .toList();
        if (!matchesSequence(skipped, expectedSteps)) {
            List<String> actualNames = skipped.stream().map(WorkflowAdmin.JournalEntry::name).toList();
            failWithMessage("Expected workflow run %s to have skipped steps %s, but skipped %s.%s",
                handle(), List.of(expectedSteps), actualNames, diagnostics());
        }
        return this;
    }

    /**
     * Asserts that the run executed exactly these compensations (with {@link StepStatus#OK}), in order.
     * Matches against compensation name, full step path, or the compensated step name (e.g. {@code "comp/book"} or {@code "book"}).
     */
    public WorkflowRunAssert<O> compensated(String... expectedCompensations) {
        Objects.requireNonNull(expectedCompensations, "expectedCompensations");
        List<WorkflowAdmin.JournalEntry> comps = details().journal().stream()
            .filter(e -> e.kind() == EventKind.COMPENSATION && e.status() == StepStatus.OK)
            .toList();
        if (!matchesCompensationSequence(comps, expectedCompensations)) {
            List<String> actualNames = comps.stream().map(WorkflowAdmin.JournalEntry::name).toList();
            failWithMessage("Expected workflow run %s to have compensated %s, but compensated %s.%s",
                handle(), List.of(expectedCompensations), actualNames, diagnostics());
        }
        return this;
    }

    /** Asserts that no compensations ran. */
    public WorkflowRunAssert<O> hasNoCompensations() {
        List<WorkflowAdmin.JournalEntry> comps = details().journal().stream()
            .filter(e -> e.kind() == EventKind.COMPENSATION)
            .toList();
        if (!comps.isEmpty()) {
            List<String> names = comps.stream().map(WorkflowAdmin.JournalEntry::name).toList();
            failWithMessage("Expected workflow run %s to have no compensations, but ran %s.%s",
                handle(), names, diagnostics());
        }
        return this;
    }

    private List<WorkflowAdmin.JournalEntry> executedStepEntries() {
        return details().journal().stream()
            .filter(e -> e.status() == StepStatus.OK && isStepKind(e.kind()))
            .toList();
    }

    private static boolean isStepKind(EventKind kind) {
        return kind == EventKind.STEP || kind == EventKind.TRANSACT || kind == EventKind.CHILD_START;
    }

    private static boolean matchesSequence(List<WorkflowAdmin.JournalEntry> entries, String[] expected) {
        if (entries.size() != expected.length) {
            return false;
        }
        for (int i = 0; i < expected.length; i++) {
            WorkflowAdmin.JournalEntry e = entries.get(i);
            String want = expected[i];
            if (!want.equals(e.name()) && !want.equals(e.stepPath())) {
                return false;
            }
        }
        return true;
    }

    private static boolean matchesCompensationSequence(List<WorkflowAdmin.JournalEntry> entries, String[] expected) {
        if (entries.size() != expected.length) {
            return false;
        }
        for (int i = 0; i < expected.length; i++) {
            WorkflowAdmin.JournalEntry e = entries.get(i);
            String want = expected[i];
            String stripped = e.stepPath().startsWith("comp/") ? e.stepPath().substring("comp/".length()) : e.stepPath();
            if (!want.equals(e.name()) && !want.equals(e.stepPath()) && !want.equals(stripped)) {
                return false;
            }
        }
        return true;
    }

    // ---- published state, children, activations ----

    public <V> WorkflowRunAssert<O> publishedState(Class<V> stateType, V expected) {
        Objects.requireNonNull(stateType, "stateType");
        Objects.requireNonNull(expected, "expected");
        Optional<V> actualState = handle().query(stateType);
        if (actualState.isEmpty() || !Objects.equals(expected, actualState.get())) {
            failWithMessage("Expected workflow run %s to have published state %s=<%s>, but was <%s>.%s",
                handle(), stateType.getSimpleName(), expected, actualState.orElse(null), diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> hasPublishedState(Class<?> stateType) {
        Objects.requireNonNull(stateType, "stateType");
        if (handle().query(stateType).isEmpty()) {
            failWithMessage("Expected workflow run %s to have published state of type %s, but none was published.%s",
                handle(), stateType.getSimpleName(), diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> hasChildren(int expectedCount) {
        RunHandle<O> h = handle();
        List<WorkflowAdmin.RunInfo> children = h.operations().store().list(
            WorkflowAdmin.RunQuery.all().parentRunId(h.id()).page(Integer.MAX_VALUE, 0));
        if (children.size() != expectedCount) {
            failWithMessage("Expected workflow run %s to have %d child run(s), but had %d.%s",
                h, expectedCount, children.size(), diagnostics());
        }
        return this;
    }

    public WorkflowRunAssert<O> hasNoChildren() {
        return hasChildren(0);
    }

    public WorkflowRunAssert<O> hasFailedActivations(int expectedCount) {
        int actualCount = details().run().failedActivations();
        if (actualCount != expectedCount) {
            failWithMessage("Expected workflow run %s to have %d failed activation(s), but had %d.%s",
                handle(), expectedCount, actualCount, diagnostics());
        }
        return this;
    }
}
