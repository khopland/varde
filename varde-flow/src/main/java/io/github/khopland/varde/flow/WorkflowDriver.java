package io.github.khopland.varde.flow;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The handler of a workflow's driver topic: one task execution is one activation of the run named by the task's
 * identifier.
 *
 * <ol>
 *   <li>Starts the activation (a new fence number); a finished or missing run is a no-op success.</li>
 *   <li>Runs the workflow against the run's journal.</li>
 *   <li>Acts on how it ended: completed (finish the run), parked on a timer or signal (finish the task, staging a delayed wake-up), threw (retry
 *       with the workflow's policy, then fail the run), diverged from its journal (mark the run stuck and
 *       dead-letter the task), or lost its fence (stop: a newer activation owns the run).</li>
 * </ol>
 */
final class WorkflowDriver<I, O> implements TaskHandler<String> {

    private static final Logger log = LoggerFactory.getLogger(WorkflowDriver.class);
    private static final int MAX_STACK_TRACE = 8_000;

    private final WorkflowDefinition<I, O> def;
    private final Supplier<FlowRuntime> runtime;
    private final FlowTestHooks hooks;
    private final Consumer<FlowRuntime> afterActivation;

    WorkflowDriver(WorkflowDefinition<I, O> def, Supplier<FlowRuntime> runtime, FlowTestHooks hooks,
                   Consumer<FlowRuntime> afterActivation) {
        this.def = def;
        this.runtime = runtime;
        this.hooks = hooks;
        this.afterActivation = afterActivation;
    }

    @Override
    public Decision handle(Task<String> task) throws Exception {
        FlowRuntime rt = runtime.get();
        try {
            return activateAndRun(rt, task);
        } finally {
            afterActivation.accept(rt);
        }
    }

    private Decision activateAndRun(FlowRuntime rt, Task<String> task) throws Exception {
        UUID runId;
        try {
            runId = UUID.fromString(task.identifier());
        } catch (IllegalArgumentException e) {
            return Decision.deadLetter(new IllegalArgumentException(
                "Driver task identifier '" + task.identifier() + "' is not a run id", e));
        }
        FlowStore store = rt.flowStore();
        FlowStore.ActivatedRun activated = store.activateWithJournal(runId, def.name(), rt.now());
        if (activated == null) {
            return Decision.success();
        }
        FlowStore.Activation activation = activated.activation();
        Outcome outcome = new Outcome(rt, task, runId, activation.activation(), activation.generation());
        Map<String, Map<Integer, FlowStore.Event>> journal = activated.journal();
        if (activation.compensating()) {
            return runCompensationActivation(rt, task, runId, activation, journal, outcome);
        }
        if (activation.cancelRequested()) {
            if (journal.isEmpty()) {
                return outcome.cancelled();
            }
            return runCancelWithPotentialCompensation(rt, task, runId, activation, journal, outcome);
        }
        FlowContext flow = new FlowContext(def, rt, hooks, task, runId, activation, journal);

        I input;
        try {
            input = decodeInput(rt, activation);
        } catch (CheckpointException e) {
            return outcome.stuck(e);
        }

        O output;
        Throwable thrown = null;
        try {
            output = ScopedValue.where(FlowScope.CURRENT_FLOW, flow)
                .call(() -> def.workflow().run(flow, input));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (Exception | ActivationExit e) {
            output = null;
            thrown = e;
        }
        Throwable abort = flow.abort();
        if (abort != null) {
            if (thrown != null && !abort.equals(thrown)) {
                abort.addSuppressed(thrown);
            }
            thrown = abort;
        }

        CheckpointValues.Stored stored = null;
        if (thrown == null) {
            try {
                flow.verifyFullyReplayed();
                stored = rt.values().encode("output of workflow '" + def.name() + "'", output,
                    CheckpointValues.Declared.exact(def.ref().outputType().type()), rt.engineCodecs());
            } catch (CheckpointException e) {
                thrown = e;
            }
        }

        return switch (thrown) {
            case null -> outcome.completed(stored);
            case ActivationExit exit -> outcome.exited(exit, flow);
            case FenceLostException lost -> outcome.fenceLost(lost);
            case CheckpointException code -> outcome.stuck(code);
            case Exception failure -> outcome.failed(failure, flow);
            default -> throw new IllegalStateException("Unexpected activation failure", thrown);
        };
    }

    private Decision runCancelWithPotentialCompensation(FlowRuntime rt, Task<String> task, UUID runId,
                                                        FlowStore.Activation activation,
                                                        Map<String, Map<Integer, FlowStore.Event>> journal,
                                                        Outcome outcome) throws Exception {
        I input;
        try {
            input = decodeInput(rt, activation);
        } catch (CheckpointException e) {
            return outcome.stuck(e);
        }
        FlowContext replayFlow = new FlowContext(def, rt, hooks, task, runId, activation, journal, true);
        Decision replayFailure = replayForCompensations(replayFlow, input, outcome);
        if (replayFailure != null) {
            return replayFailure;
        }
        if (!replayFlow.hasCompensations()) {
            return outcome.cancelled();
        }
        if (!rt.flowStore().beginCompensation(runId, activation.activation(), activation.generation(), null, rt.now())) {
            return outcome.superseded();
        }
        return executeCompensations(replayFlow, outcome, true, null);
    }

    private Decision runCompensationActivation(FlowRuntime rt, Task<String> task, UUID runId,
                                               FlowStore.Activation activation,
                                               Map<String, Map<Integer, FlowStore.Event>> journal,
                                               Outcome outcome) throws Exception {
        I input;
        try {
            input = decodeInput(rt, activation);
        } catch (CheckpointException e) {
            return outcome.stuck(e);
        }
        FlowContext replayFlow = new FlowContext(def, rt, hooks, task, runId, activation, journal, true);
        Decision replayFailure = replayForCompensations(replayFlow, input, outcome);
        if (replayFailure != null) {
            return replayFailure;
        }
        FlowStore.Event triggerEvent = journal.getOrDefault("comp", Map.of()).get(0);
        FlowError forwardError = triggerEvent != null && triggerEvent.error() != null
            ? triggerEvent.error()
            : activation.error();
        return executeCompensations(replayFlow, outcome, activation.cancelRequested(), forwardError);
    }

    /**
     * Replays already-recorded steps in {@code replayOnly} mode to collect registered compensations.
     * Returns null when replay finished normally or stopped at the first unrecorded step; returns a
     * {@link Decision} if replay aborted due to fence loss, crash hook, or non-determinism.
     */
    private @Nullable Decision replayForCompensations(FlowContext replayFlow, I input, Outcome outcome)
        throws Exception {
        Throwable thrown = null;
        try {
            ScopedValue.where(FlowScope.CURRENT_FLOW, replayFlow)
                .call(() -> def.workflow().run(replayFlow, input));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (Exception | ActivationExit e) {
            thrown = e;
        }
        Throwable abort = replayFlow.abort();
        if (abort != null) {
            thrown = abort;
        }
        return switch (thrown) {
            case null -> null;
            case ActivationExit exit -> exit.isReplayStopped() ? null : outcome.exited(exit, replayFlow);
            case FenceLostException lost -> outcome.fenceLost(lost);
            case CheckpointException code -> outcome.stuck(code);
            case Exception ignored -> null; // forward failure reached during replay; compensations are collected
            default -> throw new IllegalStateException("Unexpected replay failure", thrown);
        };
    }

    private Decision executeCompensations(FlowContext flow, Outcome outcome, boolean cancelled,
                                          @Nullable FlowError forwardError) throws Exception {
        try {
            flow.runCompensations();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (ActivationExit exit) {
            return outcome.exited(exit, flow);
        } catch (FenceLostException lost) {
            return outcome.fenceLost(lost);
        } catch (CheckpointException code) {
            return outcome.stuck(code);
        } catch (Exception compFailure) {
            return outcome.compensationFailed(compFailure);
        }
        if (cancelled) {
            return outcome.cancelled();
        }
        return outcome.finishFailed(forwardError != null ? forwardError : errorOf(new IllegalStateException("Run failed")));
    }

    @SuppressWarnings({"unchecked", "NullAway"}) // a workflow's input may be null
    private I decodeInput(FlowRuntime rt, FlowStore.Activation activation) {
        CheckpointValues.Stored stored = new CheckpointValues.Stored(null, activation.inputContentType(), activation.input());
        return (I) rt.values().decode("input of workflow '" + def.name() + "'", stored,
            CheckpointValues.Declared.exact(def.ref().inputType().type()), rt.engineCodecs());
    }

    /** Records how one activation ended and picks the driver task's decision. */
    private final class Outcome {
        private final FlowRuntime rt;
        private final Task<String> task;
        private final UUID runId;
        private final long activation;
        private final int generation;

        Outcome(FlowRuntime rt, Task<String> task, UUID runId, long activation, int generation) {
            this.rt = rt;
            this.task = task;
            this.runId = runId;
            this.activation = activation;
            this.generation = generation;
        }

        Decision completed(CheckpointValues.@Nullable Stored output) throws SQLException {
            Instant now = rt.now();
            FlowStore.FinishResult result = rt.flowStore().finish(runId, activation, RunStatus.COMPLETED, output, null,
                now, expiry(now));
            if (!result.finished()) {
                return superseded();
            }
            wakeParent(result.parent());
            return Decision.success();
        }

        Decision cancelled() throws SQLException {
            Instant now = rt.now();
            FlowStore.FinishResult result = rt.flowStore().finish(runId, activation, RunStatus.CANCELLED, null, null,
                now, expiry(now));
            if (!result.finished()) {
                return superseded();
            }
            String reason = rt.flowStore().cancelReason(runId);
            for (FlowStore.RunRef child : rt.flowStore().propagateCancel(runId, reason, now)) {
                WorkflowDefinition<?, ?> childDef = rt.definition(child.workflow());
                if (childDef != null) {
                    task.push(childDef.wakeUp(child.id()).build());
                }
            }
            wakeParent(result.parent());
            return Decision.success();
        }

        /**
         * Parks the run by finishing the driver task, not with {@code Decision.later}: a later-ed task keeps its place
         * in the run's {@code SINGULAR} lane, so a signal's wake-up would queue behind it until the timer fired. The
         * timer's wake-up is instead a delayed {@code COALESCE} task pushed with the completion. A delayed task that
         * never ran does not block the lane, and a signal's push merges into it and makes it due at once.
         */
        Decision exited(ActivationExit exit, FlowContext flow) throws Exception {
            if (exit.isCrash()) {
                // A simulated crash: run the activation again, as a lease expiry would.
                return Decision.retryUncounted(Duration.ZERO, new IllegalStateException(exit.getMessage()));
            }
            if (rt.flowStore().isCancelRequested(runId)) {
                if (flow.hasCompensations()) {
                    if (!rt.flowStore().beginCompensation(runId, activation, generation, null, rt.now())) {
                        return superseded();
                    }
                    return executeCompensations(flow, this, true, null);
                }
                return cancelled();
            }
            if (exit.isContinueAsNew()) {
                CheckpointValues.Stored nextInput = exit.continueAsNewInput();
                if (nextInput == null) {
                    throw new IllegalStateException("continueAsNew exit missing input");
                }
                if (!rt.flowStore().continueAsNew(runId, activation, nextInput, rt.now())) {
                    return superseded();
                }
                task.push(def.wakeUp(runId).build());
                return Decision.success();
            }
            Instant now = rt.now();
            task.onCommit(conn -> rt.flowStore().park(conn, runId, activation, now));
            Duration wakeAfter = exit.wakeAfter();
            if (wakeAfter != null) {
                task.push(def.wakeUp(runId).delay(wakeAfter).build());
            }
            return Decision.success();
        }

        Decision fenceLost(FenceLostException e) {
            log.info("{}", e.getMessage());
            return Decision.success();
        }

        Decision stuck(CheckpointException e) throws SQLException {
            log.warn("Run {} of workflow '{}' is stuck: {}", runId, def.name(), e.getMessage());
            if (!rt.flowStore().stuck(runId, activation, errorOf(e), rt.now())) {
                return superseded();
            }
            return Decision.deadLetter(e);
        }

        Decision failed(Exception e, FlowContext flow) throws Exception {
            if (rt.flowStore().isCancelRequested(runId)) {
                if (flow.hasCompensations()) {
                    if (!rt.flowStore().beginCompensation(runId, activation, generation, null, rt.now())) {
                        return superseded();
                    }
                    return executeCompensations(flow, this, true, null);
                }
                return cancelled();
            }
            RetryPolicy policy = def.options().retryPolicy();
            RetryPolicy.FailureKind kind = policy.classify(e);
            FlowError error = errorOf(e);
            Instant now = rt.now();
            Integer failures = rt.flowStore().recordFailure(runId, activation,
                kind != RetryPolicy.FailureKind.NOT_COUNTED, error, now);
            if (failures == null) {
                return superseded();
            }
            boolean exhausted = kind == RetryPolicy.FailureKind.COUNTED && failures >= policy.maxAttempts();
            if (kind == RetryPolicy.FailureKind.DEAD_LETTER || exhausted) {
                log.warn("Run {} of workflow '{}' failed after {} failed activation(s): {}", runId, def.name(),
                    failures, error);
                if (flow.hasCompensations()) {
                    if (!rt.flowStore().beginCompensation(runId, activation, generation, error, now)) {
                        return superseded();
                    }
                    return executeCompensations(flow, this, false, error);
                }
                return finishFailed(error);
            }
            return Decision.retryUncounted(backoff(policy, Math.max(1, failures)), e);
        }

        Decision finishFailed(FlowError error) throws SQLException {
            Instant now = rt.now();
            FlowStore.FinishResult result = rt.flowStore().finish(runId, activation, RunStatus.FAILED, null, error,
                now, expiry(now));
            if (!result.finished()) {
                return superseded();
            }
            wakeParent(result.parent());
            return Decision.success();
        }

        Decision compensationFailed(Exception e) throws SQLException {
            RetryPolicy policy = def.options().retryPolicy();
            RetryPolicy.FailureKind kind = policy.classify(e);
            FlowError error = errorOf(e);
            Instant now = rt.now();
            Integer failures = rt.flowStore().recordFailure(runId, activation,
                kind != RetryPolicy.FailureKind.NOT_COUNTED, error, now);
            if (failures == null) {
                return superseded();
            }
            boolean exhausted = kind == RetryPolicy.FailureKind.COUNTED && failures >= policy.maxAttempts();
            if (kind == RetryPolicy.FailureKind.DEAD_LETTER || exhausted) {
                log.warn("Run {} of workflow '{}' failed compensation after {} failed activation(s): {}",
                    runId, def.name(), failures, error);
                if (!rt.flowStore().compensationFailed(runId, activation, error, now)) {
                    return superseded();
                }
                return Decision.deadLetter(e);
            }
            return Decision.retryUncounted(backoff(policy, Math.max(1, failures)), e);
        }

        private void wakeParent(FlowStore.@Nullable ParentRef parent) {
            if (parent == null || parent.status().isTerminal()
                || parent.status() == RunStatus.STUCK || parent.status() == RunStatus.COMPENSATION_FAILED) {
                return;
            }
            WorkflowDefinition<?, ?> parentDef = rt.definition(parent.workflow());
            if (parentDef != null) {
                task.push(parentDef.wakeUp(parent.id()).build());
            }
        }

        private Decision superseded() {
            log.info("Activation {} of run {} of workflow '{}' was superseded; leaving the run to the newer one",
                activation, runId, def.name());
            return Decision.success();
        }

        private Instant expiry(Instant now) {
            return now.plus(def.options().retention());
        }
    }

    /** The policy's backoff before retry number {@code failures}, with its jitter. */
    static Duration backoff(RetryPolicy policy, int failures) {
        double millis = (double) policy.initialDelay().toMillis() * Math.pow(policy.multiplier(), failures - 1);
        millis = Math.min(millis, (double) policy.maxDelay().toMillis());
        if (policy.jitter() > 0) {
            millis *= 1.0 - policy.jitter() * ThreadLocalRandom.current().nextDouble();
        }
        return Duration.ofMillis(Math.max(0, Math.round(millis)));
    }

    static FlowError errorOf(Throwable e) {
        StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace));
        String stack = trace.toString();
        if (stack.length() > MAX_STACK_TRACE) {
            stack = stack.substring(0, MAX_STACK_TRACE) + "\n\t... truncated";
        }
        return new FlowError(e.getClass().getName(), e.getMessage(), stack);
    }
}
