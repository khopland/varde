package io.github.khopland.varde.workflow;

import io.github.khopland.varde.junit.VardeTester;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** Drives runs by hand, on an engine with a {@link VardeTester} and manual processing. */
@Experimental
public final class WorkflowTester {

    private static final int MOST = 10_000;

    private final VardeWorkflows workflows;
    private final VardeTester tester;

    private WorkflowTester(VardeWorkflows workflows, VardeTester tester) {
        this.workflows = workflows;
        this.tester = tester;
    }

    public static WorkflowTester of(VardeWorkflows workflows, VardeTester tester) {
        return new WorkflowTester(workflows, tester);
    }

    public <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
        return workflows.start(workflow, businessKey, input);
    }

    /** Executes this run and all others until it has finished or nothing more happens without a signal or a later time. */
    public RunStatus drive(RunHandle<?> run) {
        settle(run, () -> run.status().isTerminal() || step() == 0);
        return run.status();
    }

    /** Executes all runs until nothing more happens without a signal or a later time. */
    public void driveAll() {
        settle("The workflows", () -> step() == 0);
    }

    private static void settle(Object what, BooleanSupplier isSettled) {
        for (int i = 0; !isSettled.getAsBoolean(); i++) {
            if (i == MOST) {
                throw new AssertionError(what + " did not settle after " + MOST + " steps");
            }
        }
    }

    private int step() {
        return workflows.definitions().keySet().stream().mapToInt(name -> tester.step(WorkflowDefinition.topic(name))).sum();
    }

    /** Executes a run until it has finished, and moves the clock forward when the run waits for a time. */
    public <O> RunOutcome<O> runToEnd(RunHandle<O> run) {
        for (int i = 0; i < MOST; i++) {
            RunStatus status = drive(run);
            if (status.isTerminal()) {
                return run.outcome().orElseThrow();
            }
            if (status == RunStatus.STUCK || status == RunStatus.COMPENSATION_FAILED) {
                throw new AssertionError(run + " is " + status + ": "
                    + workflows.admin().run(run.id()).map(WorkflowAdmin.RunInfo::error).orElse(null));
            }
            Instant due = workflows.engine().store.nextActivation(run.id());
            if (due == null || due.equals(Instant.MAX)) {
                if (run.status() != status) {
                    continue; // a worker has just handled the last message
                }
                throw new AssertionError(run + " is " + status + " with nothing scheduled"
                    + (status == RunStatus.WAITING ? " (it waits for a signal; send it first)" : ""));
            }
            Duration wait = Duration.between(workflows.engine().now(), due);
            if (!wait.isNegative()) {
                tester.advanceClock(wait.plusMillis(1));
            }
        }
        throw new AssertionError(run + " did not finish after " + MOST + " clock moves");
    }

    /**
     * Executes a run as if the node crashed after each step it recorded, and returns its output. A step that a crash would
     * repeat then runs twice, which shows whether it is safe to do so.
     */
    public <I, O> @Nullable O crashAfterEachStep(
        Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input
    ) {
        String run = WorkflowDescriptor.resolve(workflow).name() + "/" + Objects.requireNonNull(businessKey, "businessKey");
        workflows.engine().crashing.add(run);
        try {
            RunHandle<O> handle = workflows.start(workflow, businessKey, input);
            RunOutcome<O> outcome = runToEnd(handle);
            if (outcome instanceof RunOutcome.Completed<O>(O output)) {
                return output;
            }
            throw new AssertionError(handle + " did not complete: " + outcome);
        } finally {
            workflows.engine().crashing.remove(run);
        }
    }

    /**
     * Goes through the journal of a run that another version of the code has left, with the code that is registered now,
     * and says whether it fits. It executes no step and changes nothing.
     */
    public ReplayResult replay(RunSnapshot snapshot) {
        WorkflowDefinition<?, ?> definition = workflows.definitions().get(snapshot.workflowName());
        Checks.that(definition != null, "Workflow '" + snapshot.workflowName() + "' is not registered");
        return Replay.of(Objects.requireNonNull(definition), workflows.engine().values(), snapshot);
    }

    public void advance(Duration duration) {
        tester.advanceClock(duration);
    }
}
