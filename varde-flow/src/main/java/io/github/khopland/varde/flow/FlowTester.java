package io.github.khopland.varde.flow;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import io.github.khopland.varde.junit.VardeTester;

import org.jspecify.annotations.Nullable;

/**
 * Drives workflow runs in tests, on {@code varde-junit}'s {@link VardeTester} and its movable clock, so timers and
 * retry backoffs pass without real waiting. Needs {@code varde-junit} on the test classpath:
 *
 * <pre>{@code
 * @RegisterExtension
 * VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b.configure(flows));
 *
 * @Test
 * void fulfilsOrder() {
 *     FlowTester flowTester = FlowTester.of(flows, ext.tester());
 *     RunHandle<Receipt> run = flowTester.start(OrderFulfillment.REF, "order-1", request);
 *     assertThat(flowTester.runToEnd(run)).isInstanceOf(RunOutcome.Completed.class);
 *
 *     // every prefix of the journal replays to the same result
 *     assertThat(flowTester.crashAfterEachStep(OrderFulfillment.REF, "order-2", request)).isNotNull();
 * }
 * }</pre>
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

    /** Starts a run; see {@link VardeFlows#start(WorkflowRef, String, Object)}. */
    public <I, O> RunHandle<O> start(WorkflowRef<I, O> ref, String businessKey, @Nullable I input) {
        return flows.start(ref, businessKey, input);
    }

    /** Starts a run of {@code workflow}; see {@link Workflow#start(String, Object)}. */
    public <I, O> RunHandle<O> start(Workflow<I, O> workflow, String businessKey, @Nullable I input) {
        Objects.requireNonNull(workflow, "workflow");
        return flows.start(workflow.ref(), businessKey, input);
    }

    /**
     * Runs the run's due activations, one at a time, until it finished, got stuck, or waits for something that is not
     * due yet (a timer or a retry backoff). Does not move the clock.
     *
     * @return the run's status afterwards
     */
    public RunStatus drive(RunHandle<?> run) {
        Objects.requireNonNull(run, "run");
        WorkflowDefinition<?, ?> def = flows.definition(run.workflow());
        for (int i = 0; i < MAX_ACTIVATIONS; i++) {
            if (run.status().isTerminal()) {
                return run.status();
            }
            // Step the run's topic and any registered child workflow topics until nothing is due.
            int stepped = tester.step(def.topic());
            for (String wfName : flows.registeredWorkflowNames()) {
                WorkflowDefinition<?, ?> other = flows.definitionByName(wfName);
                if (other != null && !other.topic().equals(def.topic())) {
                    stepped += tester.step(other.topic());
                }
            }
            if (stepped == 0) {
                return run.status();
            }
        }
        throw new AssertionError(run + " did not settle after " + MAX_ACTIVATIONS + " activations");
    }

    /**
     * Runs the run to its end, moving the clock forward whenever it waits for a timer, a wait's timeout or a retry
     * backoff.
     *
     * @throws AssertionError if the run gets stuck, or waits for a signal that was not sent
     */
    public <O> RunOutcome<O> runToEnd(RunHandle<O> run) {
        Objects.requireNonNull(run, "run");
        WorkflowDefinition<?, ?> def = flows.definition(run.workflow());
        for (int i = 0; i < MAX_ACTIVATIONS; i++) {
            RunStatus status = drive(run);
            if (status.isTerminal()) {
                return run.outcome().orElseThrow();
            }
            if (status == RunStatus.STUCK) {
                throw new AssertionError(run + " is stuck: " + error(run));
            }
            Instant due = nextActivation(def, run);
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
     * Starts a run and runs it to its end (see {@link #runToEnd}) while simulating a crash right after every journal
     * entry it records: each activation records one new entry, stops, and the next activation replays the whole
     * journal before it continues. A workflow that is not deterministic gets stuck ({@link NonDeterminismException})
     * and fails the test.
     *
     * @return the run's output
     * @throws AssertionError if the run gets stuck or does not complete
     */
    public <I, O> @Nullable O crashAfterEachStep(WorkflowRef<I, O> ref, String businessKey, @Nullable I input) {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(businessKey, "businessKey");
        FlowTestHooks hooks = flows.testHooks();
        hooks.armCrashes(ref.name(), businessKey);
        try {
            RunHandle<O> run = start(ref, businessKey, input);
            RunOutcome<O> outcome = runToEnd(run);
            if (outcome instanceof RunOutcome.Completed<O>(O output)) {
                return output;
            }
            throw new AssertionError(run + " did not complete: " + outcome);
        } finally {
            hooks.disarmCrashes(ref.name(), businessKey);
        }
    }

    /** See {@link #crashAfterEachStep(WorkflowRef, String, Object)}. */
    public <I, O> @Nullable O crashAfterEachStep(Workflow<I, O> workflow, String businessKey, @Nullable I input) {
        Objects.requireNonNull(workflow, "workflow");
        return crashAfterEachStep(workflow.ref(), businessKey, input);
    }

    /** Moves the engine clock forward; see {@link VardeTester#advanceClock(Duration)}. */
    public void advance(Duration duration) {
        tester.advanceClock(duration);
    }

    private @Nullable Instant nextActivation(WorkflowDefinition<?, ?> def, RunHandle<?> run) {
        try {
            return flows.runtime().flowStore().nextDriverRunAt(def.topic().name(), run.id());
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
