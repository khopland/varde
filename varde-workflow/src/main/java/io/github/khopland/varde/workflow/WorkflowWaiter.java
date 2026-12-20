package io.github.khopland.varde.workflow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.ExtensionJdbc;

import org.jspecify.annotations.Nullable;

/**
 * Helper for durable waits inside {@link WorkflowDriver}: timers ({@code sleep}, {@code sleepUntil}),
 * signals ({@code await}, {@code awaitAny}), and child workflows ({@code child}, {@code startChild},
 * {@code awaitChild}).
 */
final class WorkflowWaiter {

    /** Safety-net re-check interval when waiting on a child started by another run. */
    static final Duration FOREIGN_CHILD_POLL = Duration.ofSeconds(30);

    private WorkflowWaiter() {}

    // -------------------------------------------------------------------------
    // Sleep / timers
    // -------------------------------------------------------------------------

    static <I> void executeSleep(
        WorkflowRuntime rt,
        WorkflowNodes.SleepNode<I> node,
        String stepPath,
        List<WorkflowDriver.RunState<I>> active,
        Workflow.Context ctx,
        WorkflowTestHooks hooks,
        String workflowName
    ) throws Exception {
        Instant now = rt.now();
        List<WorkflowStore.BatchEventWrite> toComplete = new ArrayList<>();
        List<WorkflowDriver.RunState<I>> completingRuns = new ArrayList<>();
        List<WorkflowStore.BatchEventWrite> toArm = new ArrayList<>();
        List<WorkflowDriver.RunState<I>> armingRuns = new ArrayList<>();
        Map<UUID, Instant> deadlines = new HashMap<>();

        for (WorkflowDriver.RunState<I> st : active) {
            if (!st.isActive()) {
                continue;
            }
            WorkflowStore.Event existing = st.events.get(stepPath);
            if (existing != null && existing.status() == WorkflowStore.Event.STATUS_OK) {
                continue;
            }
            Instant deadline;
            if (existing != null && existing.status() == WorkflowStore.Event.STATUS_SKIPPED && existing.payload() != null) {
                deadline = Instant.ofEpochMilli(Long.parseLong(new String(existing.payload(), StandardCharsets.UTF_8)));
            } else {
                Workflow.Run<I> runView = st.runView(workflowName, stepPath, now);
                if (node.durationFn != null) {
                    Duration dur = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.durationFn.run(runView, ctx));
                    Objects.requireNonNull(dur, "sleep duration");
                    deadline = now.plus(dur);
                } else {
                    deadline = Objects.requireNonNull(
                        WorkflowScope.callInStep(runView.idempotencyKey(), () -> Objects.requireNonNull(node.untilFn).run(runView, ctx)),
                        "sleepUntil target"
                    );
                }
            }
            if (!deadline.isAfter(now)) {
                byte[] bytes = Long.toString(deadline.toEpochMilli()).getBytes(StandardCharsets.UTF_8);
                int ord = existing != null ? existing.ordinal() : st.nextOrdinal();
                WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                    st.runId(), st.activation.activation(), st.activation.generation(),
                    stepPath, ord, EventKind.TIMER, node.name(), WorkflowStore.Event.STATUS_OK, 1,
                    null, "text/plain", bytes, null, null, 0
                );
                if (existing != null) {
                    rt.store().fencedInsertEvent(w, now);
                    st.recordEvent(w);
                    hooks.afterCheckpoint(workflowName, st.activation.businessKey(), stepPath);
                } else {
                    toComplete.add(w);
                    completingRuns.add(st);
                }
            } else {
                deadlines.put(st.runId(), deadline);
                if (existing == null) {
                    byte[] bytes = Long.toString(deadline.toEpochMilli()).getBytes(StandardCharsets.UTF_8);
                    toArm.add(new WorkflowStore.BatchEventWrite(
                        st.runId(), st.activation.activation(), st.activation.generation(),
                        stepPath, st.nextOrdinal(), EventKind.TIMER, node.name(),
                        WorkflowStore.Event.STATUS_SKIPPED, 1,
                        null, "text/plain", bytes, null, null, 0
                    ));
                    armingRuns.add(st);
                } else {
                    st.markParked(deadline);
                }
            }
        }

        if (!toComplete.isEmpty()) {
            var committed = rt.store().fencedInsertEventsBatch(toComplete, now);
            for (int i = 0; i < completingRuns.size(); i++) {
                WorkflowDriver.RunState<I> st = completingRuns.get(i);
                if (!committed.contains(st.runId())) {
                    st.markFenceLost();
                } else {
                    st.recordEvent(toComplete.get(i));
                    hooks.afterCheckpoint(workflowName, st.activation.businessKey(), stepPath);
                }
            }
        }
        if (!toArm.isEmpty()) {
            var committed = rt.store().fencedInsertEventsBatch(toArm, now);
            for (int i = 0; i < armingRuns.size(); i++) {
                WorkflowDriver.RunState<I> st = armingRuns.get(i);
                if (!committed.contains(st.runId())) {
                    st.markFenceLost();
                } else {
                    st.recordEvent(toArm.get(i));
                    st.markParked(deadlines.get(st.runId()));
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Await single signal
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    static <I, S> void executeAwaitSignal(
        WorkflowRuntime rt,
        WorkflowNodes.AwaitSignalNode<I, S> node,
        String stepPath,
        List<WorkflowDriver.RunState<I>> active,
        Workflow.Context ctx,
        WorkflowTestHooks hooks,
        String workflowName,
        WorkflowDriver.DecisionApplier<I> decisionApplier
    ) throws Exception {
        Instant now = rt.now();
        String signalName = SpecResolver.resolveName(node.signalType);

        for (WorkflowDriver.RunState<I> st : active) {
            if (!st.isActive()) {
                continue;
            }
            WorkflowStore.Event existing = st.events.get(stepPath);
            if (existing != null && existing.status() == WorkflowStore.Event.STATUS_OK) {
                continue;
            }
            if (existing != null && existing.status() == WorkflowStore.Event.STATUS_TIMED_OUT) {
                continue;
            }

            Workflow.Run<I> runView = st.runView(workflowName, stepPath, now);
            try (Connection conn = rt.dataSource().getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    rt.store().lockRun(conn, st.runId(), st.activation.activation());
                    WorkflowStore.PendingSignal matched = null;
                    S matchedPayload = null;
                    long afterId = 0L;
                    while (matched == null) {
                        List<WorkflowStore.PendingSignal> batch =
                            rt.store().pendingSignals(conn, st.runId(), List.of(signalName), afterId, 50);
                        if (batch.isEmpty()) {
                            break;
                        }
                        for (WorkflowStore.PendingSignal sig : batch) {
                            afterId = sig.id();
                            S decoded = (S) decodeSignalPayload(rt, stepPath, node.signalType, sig);
                            if (node.filter == null || node.filter.test(runView, decoded)) {
                                matched = sig;
                                matchedPayload = decoded;
                                break;
                            }
                        }
                    }

                    if (matched != null) {
                        rt.store().consumeSignal(conn, matched.id(), st.runId(), st.activation.generation(), stepPath, now);
                        int ord = existing != null ? existing.ordinal() : st.nextOrdinal();
                        CheckpointValues.Stored stored = rt.values().encode(
                            stepPath, matchedPayload,
                            CheckpointValues.Declared.ofReturnType(node.outputSlot.typeRef().type()),
                            rt.engineCodecs());
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, ord, EventKind.SIGNAL, node.name(), WorkflowStore.Event.STATUS_OK, 1,
                            stored.valueType(), stored.contentType(), stored.payload(), null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                        if (matchedPayload != null) {
                            ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), matchedPayload);
                        }
                        hooks.afterCheckpoint(workflowName, st.activation.businessKey(), stepPath);
                        continue;
                    }

                    // No matching signal yet — check timeout
                    Instant deadline = null;
                    if (existing != null && existing.status() == WorkflowStore.Event.STATUS_SKIPPED && existing.payload() != null) {
                        deadline = Instant.ofEpochMilli(Long.parseLong(new String(existing.payload(), StandardCharsets.UTF_8)));
                    } else if (node.timeout != null) {
                        deadline = now.plus(node.timeout);
                    }

                    if (deadline != null && !deadline.isAfter(now)) {
                        int ord = existing != null ? existing.ordinal() : st.nextOrdinal();
                        byte[] bytes = Long.toString(deadline.toEpochMilli()).getBytes(StandardCharsets.UTF_8);
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, ord, EventKind.SIGNAL, node.name(), WorkflowStore.Event.STATUS_TIMED_OUT, 1,
                            null, "text/plain", bytes, null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                        Workflow.RunDecision<I> onTimeout = node.onTimeout;
                        if (onTimeout != null) {
                            WorkflowDecision decision = WorkflowScope.callInStep(
                                runView.idempotencyKey(), () -> onTimeout.run(runView, ctx));
                            decisionApplier.apply(st, decision, stepPath);
                        }
                        continue;
                    }

                    if (deadline != null && existing == null) {
                        byte[] bytes = Long.toString(deadline.toEpochMilli()).getBytes(StandardCharsets.UTF_8);
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, st.nextOrdinal(), EventKind.SIGNAL, node.name(),
                            WorkflowStore.Event.STATUS_SKIPPED, 1,
                            null, "text/plain", bytes, null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                    } else {
                        conn.commit();
                    }
                    st.markParked(deadline);
                } catch (FenceLostException lost) {
                    ExtensionJdbc.rollbackQuietly(conn, lost);
                    st.markFenceLost();
                } catch (Throwable t) {
                    ExtensionJdbc.rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // AwaitAny composite wait
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    static <I> void executeAwaitAny(
        WorkflowRuntime rt,
        WorkflowNodes.AwaitAnyNode<I> node,
        String stepPath,
        List<WorkflowDriver.RunState<I>> active,
        Workflow.Context ctx,
        WorkflowTestHooks hooks,
        String workflowName
    ) throws Exception {
        Instant now = rt.now();
        List<String> signalNames = new ArrayList<>();
        Map<String, List<Wait.Signal<?>>> signalsByName = new HashMap<>();
        for (Wait w : node.waits) {
            if (w instanceof Wait.Signal<?> sig) {
                String sn = sig.signalName();
                if (!signalsByName.containsKey(sn)) {
                    signalNames.add(sn);
                }
                signalsByName.computeIfAbsent(sn, _ -> new ArrayList<>()).add(sig);
            }
        }

        for (WorkflowDriver.RunState<I> st : active) {
            if (!st.isActive()) {
                continue;
            }
            WorkflowStore.Event existing = st.events.get(stepPath);
            if (existing != null && (existing.status() == WorkflowStore.Event.STATUS_OK
                || existing.status() == WorkflowStore.Event.STATUS_TIMED_OUT)) {
                continue;
            }

            try (Connection conn = rt.dataSource().getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    rt.store().lockRun(conn, st.runId(), st.activation.activation());
                    WorkflowStore.PendingSignal matched = null;
                    Object matchedPayload = null;
                    if (!signalNames.isEmpty()) {
                        long afterId = 0L;
                        while (matched == null) {
                            List<WorkflowStore.PendingSignal> batch =
                                rt.store().pendingSignals(conn, st.runId(), signalNames, afterId, 50);
                            if (batch.isEmpty()) {
                                break;
                            }
                            for (WorkflowStore.PendingSignal sig : batch) {
                                afterId = sig.id();
                                List<Wait.Signal<?>> candidates = signalsByName.get(sig.signalName());
                                if (candidates == null) {
                                    continue;
                                }
                                for (Wait.Signal<?> cand : candidates) {
                                    Object decoded = decodeSignalPayload(rt, stepPath, cand.signalType(), sig);
                                    java.util.function.Predicate<Object> pred =
                                        (java.util.function.Predicate<Object>) cand.filter();
                                    if (pred == null || pred.test(decoded)) {
                                        matched = sig;
                                        matchedPayload = decoded;
                                        break;
                                    }
                                }
                                if (matched != null) {
                                    break;
                                }
                            }
                        }
                    }

                    if (matched != null) {
                        rt.store().consumeSignal(conn, matched.id(), st.runId(), st.activation.generation(), stepPath, now);
                        WaitResult result = new WaitResult.Signalled(matched.signalName(), matchedPayload);
                        CheckpointValues.Stored stored = rt.values().encode(
                            stepPath, matchedPayload, CheckpointValues.Declared.NONE, rt.engineCodecs());
                        int ord = existing != null ? existing.ordinal() : st.nextOrdinal();
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, ord, EventKind.WAIT_ANY, matched.signalName(), WorkflowStore.Event.STATUS_OK, 1,
                            stored.valueType(), stored.contentType(), stored.payload(), null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                        ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), result);
                        hooks.afterCheckpoint(workflowName, st.activation.businessKey(), stepPath);
                        continue;
                    }

                    Instant deadline = null;
                    if (existing != null && existing.status() == WorkflowStore.Event.STATUS_SKIPPED && existing.payload() != null) {
                        deadline = Instant.ofEpochMilli(Long.parseLong(new String(existing.payload(), StandardCharsets.UTF_8)));
                    } else {
                        for (Wait w : node.waits) {
                            Instant candidate = switch (w) {
                                case Wait.Timer t -> now.plus(t.duration());
                                case Wait.Until u -> u.deadline();
                                case Wait.Signal<?> _ -> null;
                            };
                            if (candidate != null && (deadline == null || candidate.isBefore(deadline))) {
                                deadline = candidate;
                            }
                        }
                    }

                    if (deadline != null && !deadline.isAfter(now)) {
                        WaitResult result = new WaitResult.TimedOut(deadline);
                        byte[] bytes = Long.toString(deadline.toEpochMilli()).getBytes(StandardCharsets.UTF_8);
                        int ord = existing != null ? existing.ordinal() : st.nextOrdinal();
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, ord, EventKind.WAIT_ANY, node.name(), WorkflowStore.Event.STATUS_TIMED_OUT, 1,
                            null, "text/plain", bytes, null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                        ctx.putRestored(st.runId(), node.outputSlot.toContextSlot(), result);
                        hooks.afterCheckpoint(workflowName, st.activation.businessKey(), stepPath);
                        continue;
                    }

                    if (deadline != null && existing == null) {
                        byte[] bytes = Long.toString(deadline.toEpochMilli()).getBytes(StandardCharsets.UTF_8);
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            stepPath, st.nextOrdinal(), EventKind.WAIT_ANY, node.name(),
                            WorkflowStore.Event.STATUS_SKIPPED, 1,
                            null, "text/plain", bytes, null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                    } else {
                        conn.commit();
                    }
                    st.markParked(deadline);
                } catch (FenceLostException lost) {
                    ExtensionJdbc.rollbackQuietly(conn, lost);
                    st.markFenceLost();
                } catch (Throwable t) {
                    ExtensionJdbc.rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Child workflows
    // -------------------------------------------------------------------------

    static <I, CI, CO> void executeChild(
        WorkflowRuntime rt,
        WorkflowNodes.ChildNode<I, CI, CO> node,
        String stepPath,
        List<WorkflowDriver.RunState<I>> active,
        Workflow.Context ctx,
        WorkflowTestHooks hooks,
        String workflowName,
        WorkflowDriver.FailureHandler<I> failureHandler
    ) throws Exception {
        Instant now = rt.now();
        WorkflowDefinition<CI, CO> childDef = rt.workflows().definition(node.childDescriptor);
        String startPath = node.awaitImmediately ? stepPath + "/start" : stepPath;

        for (WorkflowDriver.RunState<I> st : active) {
            if (!st.isActive()) {
                continue;
            }
            if (node.awaitImmediately && st.events.containsKey(stepPath)) {
                continue;
            }
            WorkflowStore.Event startEv = st.events.get(startPath);
            UUID childId;
            if (startEv != null && startEv.payload() != null) {
                childId = UUID.fromString(new String(startEv.payload(), StandardCharsets.UTF_8));
            } else {
                Workflow.Run<I> runView = st.runView(workflowName, startPath, now);
                CI childInput = WorkflowScope.callInStep(runView.idempotencyKey(), () -> node.inputFn.run(runView, ctx));
                String childKey = node.childOptions.businessKey() != null
                    ? node.childOptions.businessKey()
                    : st.runId() + "/" + stepPath;
                KeyUniqueness uniqueness = node.childOptions.startOptions().keyUniqueness() != null
                    ? node.childOptions.startOptions().keyUniqueness()
                    : childDef.options().keyUniqueness();
                CheckpointValues.Stored encodedInput = rt.values().encode(
                    "input of child workflow '" + childDef.name() + "'",
                    childInput,
                    CheckpointValues.Declared.exact(childDef.inputType().type()),
                    rt.engineCodecs()
                );

                UUID candidateId = UUID.randomUUID();
                Varde.Pusher pusher;
                try (Connection conn = rt.dataSource().getConnection()) {
                    boolean prevAuto = conn.getAutoCommit();
                    conn.setAutoCommit(false);
                    try {
                        rt.store().lockRun(conn, st.runId(), st.activation.activation());
                        boolean inserted = rt.store().insertChildRun(
                            conn, candidateId, childDef.name(), childKey, uniqueness,
                            childDef.options().version(), st.runId(), stepPath,
                            node.childOptions.onParentCancel(),
                            encodedInput.contentType(), encodedInput.payload(), now
                        );
                        pusher = rt.varde().on(conn);
                        if (inserted) {
                            childId = candidateId;
                            enqueueDriverTask(pusher, childDef.topicName(), childId, node.childOptions.startOptions(), now);
                        } else {
                            UUID existingChild = rt.store().findClaimingRun(conn, childDef.name(), childKey, now);
                            if (existingChild == null) {
                                throw new IllegalStateException("Conflict inserting child run for key '" + childKey + "'");
                            }
                            childId = existingChild;
                        }
                        byte[] idBytes = childId.toString().getBytes(StandardCharsets.UTF_8);
                        WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                            st.runId(), st.activation.activation(), st.activation.generation(),
                            startPath, st.nextOrdinal(), EventKind.CHILD_START, childDef.name(),
                            WorkflowStore.Event.STATUS_OK, 1,
                            null, "text/plain", idBytes, null, null, 0
                        );
                        rt.store().fenceOnConnection(conn, st.runId(), st.activation.activation(), now);
                        rt.store().insertEventOnConnection(conn, w, now);
                        conn.commit();
                        st.recordEvent(w);
                    } catch (FenceLostException lost) {
                        ExtensionJdbc.rollbackQuietly(conn, lost);
                        st.markFenceLost();
                        continue;
                    } catch (Throwable t) {
                        ExtensionJdbc.rollbackQuietly(conn, t);
                        throw t;
                    } finally {
                        ExtensionJdbc.restoreAutoCommit(conn, prevAuto);
                    }
                }
                pusher.afterCommit();
                hooks.afterCheckpoint(workflowName, st.activation.businessKey(), startPath);
            }

            if (node.awaitImmediately) {
                awaitChildResult(rt, st, childId, childDef.outputType(), stepPath, node.name(), node.outputSlot, ctx, hooks, workflowName, failureHandler);
            }
        }
    }

    static <I> void executeAwaitChild(
        WorkflowRuntime rt,
        WorkflowNodes.AwaitChildNode<I> node,
        String stepPath,
        String pathPrefix,
        List<WorkflowDriver.RunState<I>> active,
        Workflow.Context ctx,
        WorkflowTestHooks hooks,
        String workflowName,
        WorkflowDriver.FailureHandler<I> failureHandler
    ) throws Exception {
        String startPath = pathPrefix.isEmpty() ? node.startChildStepName : pathPrefix + "/" + node.startChildStepName;
        for (WorkflowDriver.RunState<I> st : active) {
            if (!st.isActive() || st.events.containsKey(stepPath)) {
                continue;
            }
            WorkflowStore.Event startEv = st.events.get(startPath);
            if (startEv == null || startEv.payload() == null) {
                throw new IllegalStateException("startChild step '" + startPath + "' has not executed before '" + stepPath + "'");
            }
            UUID childId = UUID.fromString(new String(startEv.payload(), StandardCharsets.UTF_8));
            io.github.khopland.varde.TypeRef<?> outType = node.outputSlot != null
                ? node.outputSlot.typeRef()
                : io.github.khopland.varde.TypeRef.of(Void.class);
            awaitChildResult(rt, st, childId, outType, stepPath, node.name(), node.outputSlot, ctx, hooks, workflowName, failureHandler);
        }
    }

    private static <I> void awaitChildResult(
        WorkflowRuntime rt,
        WorkflowDriver.RunState<I> st,
        UUID childId,
        io.github.khopland.varde.TypeRef<?> outputType,
        String stepPath,
        String stepName,
        WorkflowNodes.@Nullable OutputSlot outputSlot,
        Workflow.Context ctx,
        WorkflowTestHooks hooks,
        String workflowName,
        WorkflowDriver.FailureHandler<I> failureHandler
    ) throws Exception {
        WorkflowStore.Result result = rt.store().readResult(childId);
        if (result == null || !result.status().isTerminal()) {
            boolean ownChild = result != null && st.runId().equals(result.parentRunId());
            st.markParked(ownChild ? null : rt.now().plus(FOREIGN_CHILD_POLL));
            return;
        }
        Instant now = rt.now();
        if (result.status() == RunStatus.COMPLETED) {
            Object decoded = null;
            if (result.outputContentType() != null && result.outputPayload() != null) {
                decoded = rt.values().decode(
                    stepPath,
                    new CheckpointValues.Stored(null, result.outputContentType(), result.outputPayload()),
                    CheckpointValues.Declared.exact(outputType.type()),
                    rt.engineCodecs()
                );
            }
            WorkflowStore.BatchEventWrite w = new WorkflowStore.BatchEventWrite(
                st.runId(), st.activation.activation(), st.activation.generation(),
                stepPath, st.nextOrdinal(), EventKind.CHILD_DONE, stepName,
                WorkflowStore.Event.STATUS_OK, 1,
                outputSlot != null ? outputSlot.typeRef().type().getTypeName() : null,
                result.outputContentType() != null ? result.outputContentType() : CheckpointValues.VOID,
                result.outputPayload() != null ? result.outputPayload() : new byte[0],
                null, null, 0
            );
            try {
                rt.store().fencedInsertEvent(w, now);
            } catch (FenceLostException lost) {
                st.markFenceLost();
                return;
            }
            st.recordEvent(w);
            if (decoded != null && outputSlot != null) {
                ctx.putRestored(st.runId(), outputSlot.toContextSlot(), decoded);
            }
            hooks.afterCheckpoint(workflowName, st.activation.businessKey(), stepPath);
        } else {
            WorkflowFailedException ex = new WorkflowFailedException(
                childId, result.status(), result.error(), result.cancelReason());
            failureHandler.failTerminal(st, WorkflowError.of(ex));
        }
    }

    static void enqueueDriverTask(Varde.Pusher pusher, String topicName, UUID runId, StartOptions options, Instant now) {
        TaskDraft.Builder<String> draft = TaskDraft.builderInternal(
            topicName, WorkflowDefinition.STRING_TYPE, runId.toString()).payload("");
        if (options.delay() != null && !options.delay().isZero()) {
            draft.delay(options.delay());
        } else if (options.runAt() != null && options.runAt().isAfter(now)) {
            draft.runAt(options.runAt());
        }
        pusher.push(draft.build());
    }

    @SuppressWarnings("unchecked")
    private static @Nullable Object decodeSignalPayload(
        WorkflowRuntime rt,
        String stepPath,
        Class<?> signalType,
        WorkflowStore.PendingSignal sig
    ) {
        if (CheckpointValues.NULL.equals(sig.contentType())) {
            return null;
        }
        PayloadCodec<Object> codec = (PayloadCodec<Object>) rt.engineCodecs().codecFor(io.github.khopland.varde.TypeRef.of(signalType));
        if (codec == null) {
            throw new CheckpointException("No PayloadCodec registered for signal type " + signalType.getName()
                + " at step '" + stepPath + "'");
        }
        return codec.decode(sig.payload());
    }
}
