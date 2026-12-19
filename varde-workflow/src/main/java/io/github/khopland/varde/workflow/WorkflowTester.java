package io.github.khopland.varde.workflow;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import io.github.khopland.varde.junit.VardeTester;

import org.jspecify.annotations.Nullable;

/**
 * Drives workflow runs in tests on {@code varde-junit}'s {@link VardeTester} and its movable clock.
 */
public final class WorkflowTester {

    private static final int MAX_ACTIVATIONS = 10_000;

    private final VardeWorkflows workflows;
    private final VardeTester tester;

    private WorkflowTester(VardeWorkflows workflows, VardeTester tester) {
        this.workflows = workflows;
        this.tester = tester;
    }

    public static WorkflowTester of(VardeWorkflows workflows, VardeTester tester) {
        return new WorkflowTester(Objects.requireNonNull(workflows, "workflows"), Objects.requireNonNull(tester, "tester"));
    }

    public <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
        return workflows.start(workflow, businessKey, input);
    }

    public <I, O> RunHandle<O> start(WorkflowClient<I, O> workflow, String businessKey, @Nullable I input) {
        Objects.requireNonNull(workflow, "workflow");
        return workflows.start(workflow.descriptor(), businessKey, input, StartOptions.defaults());
    }

    public RunStatus drive(RunHandle<?> run) {
        Objects.requireNonNull(run, "run");
        WorkflowDefinition<?, ?> def = workflows.requireDefinitionByName(run.workflowName());
        for (int i = 0; i < MAX_ACTIVATIONS; i++) {
            if (run.status().isTerminal()) {
                return run.status();
            }
            int stepped = tester.step(def.topicName());
            for (String wfName : workflows.registeredWorkflowNames()) {
                WorkflowDefinition<?, ?> other = workflows.definitionByName(wfName);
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

    /** Steps all registered workflows until idle (useful when driving a batch of runs together). */
    public void driveAll() {
        for (int i = 0; i < MAX_ACTIVATIONS; i++) {
            int stepped = 0;
            for (String wfName : workflows.registeredWorkflowNames()) {
                WorkflowDefinition<?, ?> def = workflows.definitionByName(wfName);
                if (def != null) {
                    stepped += tester.step(def.topicName());
                }
            }
            if (stepped == 0) {
                return;
            }
        }
        throw new AssertionError("Workflows did not settle after " + MAX_ACTIVATIONS + " steps");
    }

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
            Instant due = nextActivation(run);
            if (due == null) {
                throw new AssertionError(run + " is " + status + " with no activation scheduled"
                    + (status == RunStatus.WAITING ? " (it waits for a signal; send it first)" : ""));
            }
            Duration wait = Duration.between(workflows.runtime().now(), due);
            if (!wait.isNegative()) {
                tester.advanceClock(wait.plusMillis(1));
            }
        }
        throw new AssertionError(run + " did not finish after " + MAX_ACTIVATIONS + " clock moves");
    }

    public <I, O> @Nullable O crashAfterEachStep(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input
    ) {
        return crashAfterEachStep(WorkflowDescriptor.resolve(workflow), businessKey, input);
    }

    public <I, O> @Nullable O crashAfterEachStep(WorkflowClient<I, O> workflow, String businessKey, @Nullable I input) {
        Objects.requireNonNull(workflow, "workflow");
        return crashAfterEachStep(workflow.descriptor(), businessKey, input);
    }

    private <I, O> @Nullable O crashAfterEachStep(
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input
    ) {
        Objects.requireNonNull(businessKey, "businessKey");
        WorkflowTestHooks hooks = workflows.testHooks();
        hooks.armCrashes(desc.name(), businessKey);
        try {
            RunHandle<O> run = workflows.start(desc, businessKey, input, StartOptions.defaults());
            RunOutcome<O> outcome = runToEnd(run);
            if (outcome instanceof RunOutcome.Completed<O>(O output)) {
                return output;
            }
            throw new AssertionError(run + " did not complete: " + outcome);
        } finally {
            hooks.disarmCrashes(desc.name(), businessKey);
        }
    }

    public void advance(Duration duration) {
        tester.advanceClock(duration);
    }

    private @Nullable Instant nextActivation(RunHandle<?> run) {
        try {
            return workflows.runtime().store().nextTreeRunAt(run.id());
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read the next activation of " + run, e);
        }
    }

    private @Nullable WorkflowError error(RunHandle<?> run) {
        try {
            WorkflowStore.Result result = workflows.runtime().store().readResult(run.id());
            return result != null ? result.error() : null;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read " + run, e);
        }
    }
}
