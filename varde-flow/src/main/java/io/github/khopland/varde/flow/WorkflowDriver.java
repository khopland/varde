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
import org.slf4j.MDC;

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
        FlowObserver observer = rt.observer();
        long startedNanos = System.nanoTime();
        FlowStore.ActivatedRun activated = store.activateWithJournal(runId, def.name(), rt.now());
        if (activated == null) {
            observer.onActivationCompleted(def.name(), runId, 0L, FlowObserver.ActivationOutcome.SKIPPED,
                System.nanoTime() - startedNanos);
            return Decision.success();
        }
        FlowStore.Activation activation = activated.activation();
        Outcome outcome = new Outcome(rt, task, runId, activation.activation(), activation.generation());
        Map<String, Map<Integer, FlowStore.Event>> journal = activated.journal();

        String prevFlow = MDC.get("varde.flow");
        String prevRunId = MDC.get("varde.runId");
        MDC.put("varde.flow", def.name());
        MDC.put("varde.runId", runId.toString());
        FlowObserver.Scope scope = observer.openActivationScope(def.name(), runId, activation.activation());
        try {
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
                output = FlowScope.callInFlow(flow, () -> def.workflow().run(flow, input));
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
                        CheckpointValues.Declared.exact(def.outputType().type()), rt.engineCodecs());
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
        } catch (Throwable t) {
            scope.onError(t);
            throw t;
        } finally {
            try {
                FlowObserver.ActivationOutcome observed = outcome.observedOutcome();
                if (observed != null) {
                    observer.onActivationCompleted(def.name(), runId, activation.activation(), observed,
                        System.nanoTime() - startedNanos);
                }
            } finally {
                try {
                    scope.close();
                } finally {
                    restoreMdc("varde.flow", prevFlow);
                    restoreMdc("varde.runId", prevRunId);
                }
            }
        }
    }

    private static void restoreMdc(String key, @Nullable String previous) {
        if (previous == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, previous);
        }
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
        return outcome.end(replayFlow, true, null);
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
            FlowScope.callInFlow(replayFlow, () -> def.workflow().run(replayFlow, input));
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
        return outcome.finishFailed(orUnknown(forwardError));
    }

    @SuppressWarnings({"unchecked", "NullAway"}) // a workflow's input may be null
    private I decodeInput(FlowRuntime rt, FlowStore.Activation activation) {
        CheckpointValues.Stored stored = new CheckpointValues.Stored(null, activation.inputContentType(), activation.input());
        return (I) rt.values().decode("input of workflow '" + def.name() + "'", stored,
            CheckpointValues.Declared.exact(def.inputType().type()), rt.engineCodecs());
    }

    /** Records how one activation ended and picks the driver task's decision. */
    private final class Outcome {
        private final FlowRuntime rt;
        private final Task<String> task;
        private final UUID runId;
        private final long activation;
        private final int generation;
        private FlowObserver.@Nullable ActivationOutcome observed;

        Outcome(FlowRuntime rt, Task<String> task, UUID runId, long activation, int generation) {
            this.rt = rt;
            this.task = task;
            this.runId = runId;
            this.activation = activation;
            this.generation = generation;
        }

        FlowObserver.@Nullable ActivationOutcome observedOutcome() {
            return observed;
        }

        Decision completed(CheckpointValues.@Nullable Stored output) {
            observed = FlowObserver.ActivationOutcome.COMPLETED;
            return finish(RunStatus.COMPLETED, output, null);
        }

        Decision cancelled() {
            observed = FlowObserver.ActivationOutcome.CANCELLED;
            return finish(RunStatus.CANCELLED, null, null);
        }

        Decision finishFailed(FlowError error) {
            observed = FlowObserver.ActivationOutcome.FAILED;
            return finish(RunStatus.FAILED, null, error);
        }

        /**
         * Finishes the run in the driver task's completion transaction, with the wake-ups of its parent and cancelled
         * children. Finished on its own, a crash before the task completes would lose them: the next activation finds
         * a finished run and does nothing.
         */
        private Decision finish(RunStatus status, CheckpointValues.@Nullable Stored output, @Nullable FlowError error) {
            FlowStore store = rt.flowStore();
            task.onCommit(conn -> {
                Instant now = rt.now();
                FlowStore.FinishResult result = store.finish(conn, runId, activation, status, output, error, now,
                    now.plus(def.options().retention()));
                if (!result.finished()) {
                    logSuperseded();
                    return;
                }
                if (status == RunStatus.CANCELLED) {
                    String reason = store.cancelReason(conn, runId);
                    for (FlowStore.RunRef child : store.propagateCancel(conn, runId, reason, now)) {
                        WorkflowDefinition<?, ?> childDef = rt.definition(child.workflow());
                        if (childDef != null) {
                            task.push(childDef.wakeUp(child.id()).build());
                        }
                    }
                }
                wakeParent(result.parent());
            });
            return Decision.success();
        }

        /** Ends a run that goes no further: compensates first if anything it did needs that. */
        Decision end(FlowContext flow, boolean cancelled, @Nullable FlowError error) throws Exception {
            boolean compensate;
            try {
                compensate = flow.hasCompensations();
            } catch (FenceLostException lost) {
                return fenceLost(lost);
            } catch (CheckpointException code) {
                return stuck(code);
            }
            if (compensate && !rt.flowStore().beginCompensation(runId, activation, generation, error, rt.now())) {
                return superseded();
            }
            if (compensate) {
                return executeCompensations(flow, this, cancelled, error);
            }
            return cancelled ? cancelled() : finishFailed(orUnknown(error));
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
                observed = FlowObserver.ActivationOutcome.RETRIED;
                return Decision.retryUncounted(Duration.ZERO, new IllegalStateException(exit.getMessage()));
            }
            if (rt.flowStore().isCancelRequested(runId)) {
                return end(flow, true, null);
            }
            if (exit.isContinueAsNew()) {
                CheckpointValues.Stored nextInput = exit.continueAsNewInput();
                if (nextInput == null) {
                    throw new IllegalStateException("continueAsNew exit missing input");
                }
                task.onCommit(conn -> {
                    Instant now = rt.now();
                    if (rt.flowStore().continueAsNew(conn, runId, activation, generation, nextInput, now,
                        now.minus(def.options().retention()))) {
                        task.push(def.wakeUp(runId).build());
                    } else {
                        logSuperseded();
                    }
                });
                observed = FlowObserver.ActivationOutcome.CONTINUED_AS_NEW;
                return Decision.success();
            }
            Instant now = rt.now();
            task.onCommit(conn -> rt.flowStore().park(conn, runId, activation, now));
            Duration wakeAfter = exit.wakeAfter();
            if (wakeAfter != null) {
                task.push(def.wakeUp(runId).delay(wakeAfter).build());
            }
            observed = FlowObserver.ActivationOutcome.PARKED;
            return Decision.success();
        }

        Decision fenceLost(FenceLostException e) {
            log.info("{}", e.getMessage());
            observed = FlowObserver.ActivationOutcome.FENCE_LOST;
            return Decision.success();
        }

        Decision stuck(CheckpointException e) throws SQLException {
            log.warn("Run {} of workflow '{}' is stuck: {}", runId, def.name(), e.getMessage());
            if (!rt.flowStore().stuck(runId, activation, errorOf(e), rt.now())) {
                return superseded();
            }
            observed = FlowObserver.ActivationOutcome.STUCK;
            return Decision.deadLetter(e);
        }

        Decision failed(Exception e, FlowContext flow) throws Exception {
            if (rt.flowStore().isCancelRequested(runId)) {
                return end(flow, true, null);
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
                return end(flow, false, error);
            }
            observed = FlowObserver.ActivationOutcome.RETRIED;
            return Decision.retryUncounted(backoff(policy, Math.max(1, failures)), e);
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
                observed = FlowObserver.ActivationOutcome.COMPENSATION_FAILED;
                return Decision.deadLetter(e);
            }
            observed = FlowObserver.ActivationOutcome.RETRIED;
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
            logSuperseded();
            observed = FlowObserver.ActivationOutcome.FENCE_LOST;
            return Decision.success();
        }

        private void logSuperseded() {
            log.info("Activation {} of run {} of workflow '{}' was superseded; leaving the run to the newer one",
                activation, runId, def.name());
        }
    }

    private static FlowError orUnknown(@Nullable FlowError error) {
        return error != null ? error : errorOf(new IllegalStateException("Run failed"));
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
