package io.github.khopland.varde.workflow;

import io.github.khopland.varde.junit.CrashReport;
import io.github.khopland.varde.junit.CrashTest;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.workflow.RunStore.NextActivation;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.IntFunction;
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
        Instant before = null;
        for (int i = 0; i < MOST; i++) {
            RunStatus status = drive(run);
            if (status.isTerminal()) {
                return run.outcome().orElseThrow();
            }
            if (status == RunStatus.STUCK || status == RunStatus.COMPENSATION_FAILED) {
                throw new AssertionError(run + " is " + status + ": "
                    + workflows.admin().run(run.id()).map(WorkflowAdmin.RunInfo::error).orElse(null));
            }
            NextActivation next = workflows.engine().store.nextActivation(run.id());
            Instant due = next.due();
            if (due == null) {
                if (run.status() != status) {
                    continue; // a worker has just handled the last message
                }
                throw new AssertionError(run + " is " + status + " with nothing scheduled"
                    + (status == RunStatus.WAITING ? " (it waits for a signal; send it first)" : ""));
            }
            Instant later = next.later();
            if (due.equals(before) && later != null) {
                due = later; // nothing takes the message that is due, so it waits for one before it
            }
            before = next.due();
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
     * Runs a workflow once for each place where its node could die, lets the node die there, and runs {@code check} when the
     * run has ended. Each run gets a number, to make an input and data of its own from. {@link #scenario} has settings.
     *
     * {@snippet :
     * workflows.assertSurvivesEveryCrash(OrderFlow.class, run -> new Order("order-" + run),
     *     run -> assertThat(payments.chargesFor("order-" + run)).hasSize(1));
     * }
     */
    public <I, O> CrashReport assertSurvivesEveryCrash(
        Class<? extends WorkflowSpec<I, O>> workflow, IntFunction<? extends @Nullable I> input, CrashTest.Step check
    ) {
        return scenario(workflow, input).assertSurvivesEveryCrash(check);
    }

    /**
     * Runs a workflow once for each of its steps, lets that step fail, and runs {@code check} when what had completed has been
     * undone. It fails if that was not in reverse order, or if a compensation throws. {@link #scenario} has settings.
     *
     * {@snippet :
     * workflows.assertCompensates(OrderFlow.class, run -> new Order("order-" + run),
     *     run -> assertThat(stock.reservedFor("order-" + run)).isZero());
     * }
     */
    public <I, O> CompensationReport assertCompensates(
        Class<? extends WorkflowSpec<I, O>> workflow, IntFunction<? extends @Nullable I> input, CrashTest.Step check
    ) {
        return scenario(workflow, input).assertCompensates(check);
    }

    /** Runs of a workflow in which something goes wrong, each with an {@code input} made from its number. */
    public <I, O> WorkflowScenario<I, O> scenario(
        Class<? extends WorkflowSpec<I, O>> workflow, IntFunction<? extends @Nullable I> input
    ) {
        return new WorkflowScenario<>(this, workflows.engine(), tester, workflow, input);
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
