package io.github.khopland.varde.flow;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import io.github.khopland.varde.junit.VardeTester;

import org.jspecify.annotations.Nullable;

/**
 * Drives workflow runs in tests, on {@code varde-junit}'s {@link VardeTester} and its movable clock, so timers and
 * retry backoffs pass without real waiting. Needs {@code varde-junit} on the test classpath.
 */
public final class FlowTester {

    private static final int MAX_ACTIVATIONS = 10_000;

    private final VardeFlows flows;
    private final VardeTester tester;

    private FlowTester(VardeFlows flows, VardeTester tester) {
        this.flows = flows;
        this.tester = tester;
    }

    /** A tester for the workflows of {@code flows}, which must be configured on {@code tester}'s engine. */
    public static FlowTester of(VardeFlows flows, VardeTester tester) {
        return new FlowTester(Objects.requireNonNull(flows, "flows"), Objects.requireNonNull(tester, "tester"));
    }

    /** Starts a run; see {@link VardeFlows#start(Class, String, Object)}. */
    public <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
        return flows.start(workflow, businessKey, input);
    }

    /** Starts a run of {@code workflow}; see {@link Workflow#start(String, Object)}. */
    public <I, O> RunHandle<O> start(Workflow<I, O> workflow, String businessKey, @Nullable I input) {
        Objects.requireNonNull(workflow, "workflow");
        return flows.start(workflow.descriptor(), businessKey, input, StartOptions.defaults());
    }

    /**
     * Runs the run's due activations, one at a time, until it finished, got stuck, or waits for something that is not
     * due yet (a timer or a retry backoff). Does not move the clock.
     *
     * @return the run's status afterwards
     */
    public RunStatus drive(RunHandle<?> run) {
        Objects.requireNonNull(run, "run");
        WorkflowDefinition<?, ?> def = flows.requireDefinitionByName(run.workflowName());
        for (int i = 0; i < MAX_ACTIVATIONS; i++) {
            if (run.status().isTerminal()) {
                return run.status();
            }
            int stepped = tester.step(def.topicName());
            for (String wfName : flows.registeredWorkflowNames()) {
                WorkflowDefinition<?, ?> other = flows.definitionByName(wfName);
                if (other != null && !other.topicName().equals(def.topicName())) {
                    stepped += tester.step(other.topicName());
                }
            }
            if (stepped == 0) {
                return run.status();
            }
        }
        throw new AssertionError(run + " did not settle after " + MAX_ACTIVATIONS + " activations");
    }

    /**
     * Runs the run to its end, moving the clock forward whenever it, or a child run it waits on, waits for a timer, a
     * wait's timeout or a retry backoff.
     *
     * @throws AssertionError if the run gets stuck, fails to compensate, or waits for a signal that was not sent
     */
    public <O> RunOutcome<O> runToEnd(RunHandle<O> run) {
        Objects.requireNonNull(run, "run");
        for (int i = 0; i < MAX_ACTIVATIONS; i++) {
            RunStatus status = drive(run);
            if (status.isTerminal()) {
                return run.outcome().orElseThrow();
            }
            if (status == RunStatus.STUCK) {
                throw new AssertionError(run + " is stuck: " + error(run));
            }
            if (status == RunStatus.COMPENSATION_FAILED) {
                throw new AssertionError(run + " failed to compensate: " + error(run));
            }
            // A run waiting on a child is woken by the child, so the child's timers and backoffs count too
            Instant due = nextActivation(run);
            if (due == null) {
                throw new AssertionError(run + " is " + status + " with no activation scheduled"
                    + (status == RunStatus.WAITING ? " (it waits for a signal; send it first)" : ""));
            }
            Duration wait = Duration.between(flows.runtime().now(), due);
            if (!wait.isNegative()) {
                tester.advanceClock(wait.plusMillis(1));
            }
        }
        throw new AssertionError(run + " did not finish after " + MAX_ACTIVATIONS + " clock moves");
    }

    /**
     * Starts a run and runs it to its end while simulating a crash right after every journal entry it records.
     */
    public <I, O> @Nullable O crashAfterEachStep(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input
    ) {
        return crashAfterEachStep(WorkflowDescriptor.resolve(workflow), businessKey, input);
    }

    /** See {@link #crashAfterEachStep(Class, String, Object)}. */
    public <I, O> @Nullable O crashAfterEachStep(Workflow<I, O> workflow, String businessKey, @Nullable I input) {
        Objects.requireNonNull(workflow, "workflow");
        return crashAfterEachStep(workflow.descriptor(), businessKey, input);
    }

    private <I, O> @Nullable O crashAfterEachStep(
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input
    ) {
        Objects.requireNonNull(businessKey, "businessKey");
        FlowTestHooks hooks = flows.testHooks();
        hooks.armCrashes(desc.name(), businessKey);
        try {
            RunHandle<O> run = flows.start(desc, businessKey, input, StartOptions.defaults());
            RunOutcome<O> outcome = runToEnd(run);
            if (outcome instanceof RunOutcome.Completed<O>(O output)) {
                return output;
            }
            throw new AssertionError(run + " did not complete: " + outcome);
        } finally {
            hooks.disarmCrashes(desc.name(), businessKey);
        }
    }

    /** Moves the engine clock forward; see {@link VardeTester#advanceClock(Duration)}. */
    public void advance(Duration duration) {
        tester.advanceClock(duration);
    }

    private @Nullable Instant nextActivation(RunHandle<?> run) {
        try {
            return flows.runtime().flowStore().nextTreeRunAt(run.id());
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read the next activation of " + run, e);
        }
    }

    private @Nullable FlowError error(RunHandle<?> run) {
        try {
            FlowStore.Result result = flows.runtime().flowStore().readResult(run.id());
            return result != null ? result.error() : null;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read " + run, e);
        }
    }
}
