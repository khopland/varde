package io.github.khopland.varde.engine;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.IntFunction;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

final class DecisionCommitter<T> {

    private static final String IN_COMMIT_HOOK = "inside a task.onCommit hook, where hooks added now never run: "
        + "write on the connection the hook is given";

    final TopicWorker<T> worker;
    final VardeEngine engine;

    DecisionCommitter(TopicWorker<T> worker, VardeEngine engine) {
        this.worker = worker;
        this.engine = engine;
    }

    /**
     * Commits the batch's decisions, falling back to per-task commits when the batch fails, and
     * reports one {@link TaskEvent.Outcome} per row that has an entry in {@code runs} once its
     * commit has resolved (the decided outcome if it committed, {@link TaskEvent.LostClaim} if not).
     */
    NextBatch commitDecisionsWithFallback(
        List<PostgresProtocol.ClaimedRow> rows,
        @Nullable ActiveTaskHandle<T>[] handles,
        Decision[] decisions,
        int claimLimit,
        Map<Long, TaskEvent.Run> runs,
        long @Nullable [] durationNanos,
        @Nullable BatchContext @Nullable [] activeContexts
    ) {
        long commitStart = runs.isEmpty() ? 0L : System.nanoTime();
        try {
            CommitResult result = commitDecisions(rows, handles, decisions, claimLimit, activeContexts);
            if (worker.healthWindow != null) {
                recordHealthOutcomes(rows, decisions, result);
            }
            if (!runs.isEmpty()) {
                emitOutcomes(rows, handles, decisions, runs, durationNanos, EngineSupport.sinceNanos(commitStart), result);
            }
            return result.next();
        } catch (RuntimeException e) {
            if (rows.size() <= 1 || engine.healthReporter.isFenced() || engine.closed.get()) {
                if (!runs.isEmpty()) {
                    emitLost(rows, 0, decisions, runs, durationNanos, EngineSupport.sinceNanos(commitStart), e);
                }
                throw e;
            }
            // H1: Isolate per-task commits so one fenced task or bad CommitHook never strands healthy siblings!
            VardeEngine.log.warn("Batch commit failed on topic {} ({}); retrying {} tasks individually",
                worker.topicName, e.getMessage(), rows.size());
            for (int i = 0; i < rows.size(); i++) {
                PostgresProtocol.ClaimedRow row = rows.get(i);
                if (engine.healthReporter.isFenced() || engine.closed.get()) {
                    if (!runs.isEmpty()) {
                        emitLost(rows, i, decisions, runs, durationNanos, Duration.ZERO,
                            new VardeException("Engine fenced or closed before the decision was committed", e));
                    }
                    break;
                }
                @SuppressWarnings("unchecked")
                @Nullable ActiveTaskHandle<T>[] singleHandle = (@Nullable ActiveTaskHandle<T>[]) new ActiveTaskHandle<?>[] { handles[i] };
                Decision[] singleDecision = new Decision[] { decisions[i] };
                long @Nullable [] singleDur = durationNanos != null ? new long[] { durationNanos[i] } : null;
                List<PostgresProtocol.ClaimedRow> singleRow = List.of(row);
                long singleStart = runs.isEmpty() ? 0L : System.nanoTime();
                try {
                    CommitResult single = commitDecisions(singleRow, singleHandle, singleDecision, 0, activeContexts);
                    if (worker.healthWindow != null) {
                        recordHealthOutcomes(singleRow, singleDecision, single);
                    }
                    if (!runs.isEmpty()) {
                        emitOutcomes(singleRow, singleHandle, singleDecision, runs, singleDur, EngineSupport.sinceNanos(singleStart), single);
                    }
                } catch (RuntimeException singleErr) {
                    VardeEngine.log.warn("Failed to commit task {} on topic {}: {}",
                        row.taskId(), worker.topicName, singleErr.getMessage());
                    if (!runs.isEmpty()) {
                        emitLost(singleRow, 0, singleDecision, runs, singleDur, EngineSupport.sinceNanos(singleStart), singleErr);
                    }
                }
            }
            return NextBatch.NONE;
        }
    }

    /**
     * Commits the batch's decisions in one transaction. When {@code claimLimit > 0}, nothing failed and
     * the topic's claim gates allow it, the next batch is claimed in the same round trip or transaction:
     * <ul>
     *   <li>all succeeded, no hooks or staged pushes: {@code complete_and_claim} in one round trip (E1),
     *       a single auto-committed statement for both FIFO and lean SINGULAR topics;</li>
     *   <li>FIFO topics with commit hooks, staged pushes or other non-failure decisions: the completion
     *       transaction completes the successes with {@code complete_and_claim}, so the claim rides on a
     *       statement it runs anyway and commits (or rolls back) with the hooks and pushes.</li>
     * </ul>
     */
    CommitResult commitDecisions(
        List<PostgresProtocol.ClaimedRow> rows,
        @Nullable ActiveTaskHandle<T>[] handles,
        Decision[] decisions,
        int claimLimit,
        @Nullable BatchContext @Nullable [] activeContexts
    ) {
        int n = rows.size();
        // Zero-allocation fast check for the 99% case: all succeeded without detail, no hooks, no staged pushes
        boolean allSucceededPlain = n > 0;
        for (int i = 0; i < n; i++) {
            Decision d = decisions[i];
            if (!(d instanceof Decision.Success s) || s.detail() != null) {
                allSucceededPlain = false;
                break;
            }
            if (rows.get(i).batchId() != null) {
                // Batch members update their batch in the completion transaction
                allSucceededPlain = false;
                break;
            }
            ActiveTaskHandle<T> h = handles[i];
            if (h != null && (!h.commitHooks().isEmpty() || !h.stagedPushes().isEmpty())) {
                allSucceededPlain = false;
                break;
            }
        }
        List<CommitHook> precomputedContextHooks = null;
        List<ActiveTaskHandle<T>> fastPathHandles = null;
        if (allSucceededPlain && activeContexts != null) {
            fastPathHandles = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                ActiveTaskHandle<T> h = handles[i];
                if (h != null) {
                    fastPathHandles.add(h);
                }
            }
            precomputedContextHooks = collectContextHooks(activeContexts, fastPathHandles);
            if (!precomputedContextHooks.isEmpty()) {
                allSucceededPlain = false;
            }
        }
        if (allSucceededPlain) {
            return withPrefetch(claimLimit, activeContexts, fastPathHandles,
                prefetchLimit -> prefetchLimit > 0
                    ? completeAndClaimOrComplete(rows, prefetchLimit)
                    : completeOnly(rows));
        }

        List<PostgresProtocol.ClaimedRow> succeeded = new ArrayList<>();
        List<@Nullable String> succeededDetails = new ArrayList<>();
        boolean hasSucceededDetail = false;
        List<ActiveTaskHandle<T>> succeededHandles = new ArrayList<>();
        List<PostgresProtocol.ClaimedRow> cancelled = new ArrayList<>();
        List<FilteredItem> filtered = new ArrayList<>();
        List<FailedItem> failed = new ArrayList<>();
        List<LaterItem> later = new ArrayList<>();
        List<SuspendItem> suspended = new ArrayList<>();

        for (int i = 0; i < n; i++) {
            PostgresProtocol.ClaimedRow row = rows.get(i);
            Decision d = decisions[i] != null ? decisions[i] : EngineSupport.MISSING_DECISION;
            switch (d) {
                case Decision.Success s -> {
                    succeeded.add(row);
                    if (s.detail() != null) {
                        hasSucceededDetail = true;
                        succeededDetails.add(EngineSupport.formatReason(s.detail()));
                    } else {
                        succeededDetails.add(null);
                    }
                    ActiveTaskHandle<T> h = handles[i];
                    if (h != null) {
                        succeededHandles.add(h);
                    }
                }
                case Decision.Cancelled _ -> cancelled.add(row);
                case Decision.Filtered f -> filtered.add(new FilteredItem(row.taskId(), row.claimToken(), EngineSupport.formatReason(f.reason())));
                case Decision.Retry r -> failed.add(new FailedItem(
                    row.taskId(),
                    row.claimToken(),
                    (short) (r.counted() ? 0 : 1),
                    EngineSupport.formatError(outcomeStep(handles[i]), r.cause()),
                    r.retryAfter() != null ? EngineSupport.clampDelay(r.retryAfter()).toMillis() : null
                ));
                case Decision.DeadLetter dl -> failed.add(new FailedItem(
                    row.taskId(),
                    row.claimToken(),
                    (short) 2,
                    EngineSupport.formatError(outcomeStep(handles[i]), dl.cause()),
                    null
                ));
                case Decision.Later l -> later.add(new LaterItem(row.taskId(), row.claimToken(), EngineSupport.clampDelay(l.delay())));
                case Decision.Suspend s -> suspended.add(new SuspendItem(
                    row.taskId(),
                    row.claimToken(),
                    s.reason() != null ? EngineSupport.formatReason(s.reason()) : null
                ));
            }
        }

        List<CommitHook> contextHooks = precomputedContextHooks != null
            ? precomputedContextHooks
            : collectContextHooks(activeContexts, succeededHandles);

        // Fused: the completion transaction completes with complete_and_claim instead of a plain
        // completion, then runs hooks, staged pushes and the other decisions; the claim costs no extra
        // round trip. FIFO only, so no SINGULAR shard lock is held while user hooks run.
        boolean fused = !succeeded.isEmpty() && !hasSucceededDetail && engine.protocol.isFifoHint(worker.topicId);
        boolean hasSucceededDetailFinal = hasSucceededDetail;
        return withPrefetch(fused && failed.isEmpty() ? claimLimit : 0, activeContexts, succeededHandles,
            prefetchLimit -> commitInTransaction(
                rows, succeeded, succeededDetails, hasSucceededDetailFinal, succeededHandles, contextHooks,
                cancelled, filtered, failed, later, suspended, prefetchLimit));
    }

    /**
     * Commits with {@code commit}, letting it claim up to {@code claimLimit} more tasks in the same transaction when
     * this worker may claim now and its claim gates allow, then runs the batch contexts' after-commit hooks for
     * {@code succeededHandles}. Gate permits it did not use go back.
     */
    private CommitResult withPrefetch(
        int claimLimit,
        @Nullable BatchContext @Nullable [] activeContexts,
        @Nullable List<ActiveTaskHandle<T>> succeededHandles,
        IntFunction<CommitResult> commit
    ) {
        ClaimGateCoordinator.Grant grant = null;
        int prefetchLimit = 0;
        if (claimLimit > 0
            && engine.testLoseCommit.get() == null
            && !engine.isTopicHeld(worker.topicName)
            && !worker.isPaused()
            && !worker.isStopping()
            && !engine.healthReporter.isFenced()) {
            if (worker.gates.isEmpty()) {
                prefetchLimit = claimLimit;
            } else {
                ClaimGateCoordinator.Grant g = worker.gates.acquire(claimLimit);
                if (g.deferDelay() == null) {
                    grant = g;
                    prefetchLimit = g.limit();
                }
            }
        }
        int prefetchedCount = 0;
        try {
            CommitResult result = commit.apply(prefetchLimit);
            prefetchedCount = result.next().rows().size();
            if (!result.rolledBack() && activeContexts != null && succeededHandles != null) {
                runAfterCommit(activeContexts, succeededHandles);
            }
            return result;
        } finally {
            if (grant != null) {
                grant.release(prefetchedCount);
            }
        }
    }

    private void runAfterCommit(
        @Nullable BatchContext @Nullable [] activeContexts,
        List<ActiveTaskHandle<T>> succeededHandles
    ) {
        if (activeContexts == null || succeededHandles.isEmpty()) {
            return;
        }
        List<Task<?>> view = Collections.unmodifiableList(succeededHandles);
        Error fatal = null;
        for (BatchContext ctx : activeContexts) {
            if (ctx == null) {
                continue;
            }
            try {
                ctx.afterCommit(view);
            } catch (RuntimeException e) {
                VardeEngine.log.warn("BatchContext.afterCommit failed on topic {}: {}",
                    worker.topicName, e.getMessage(), e);
            } catch (Error e) {
                if (fatal == null) {
                    fatal = e;
                } else {
                    fatal.addSuppressed(e);
                }
            }
        }
        if (fatal != null) {
            throw fatal;
        }
    }

    private List<CommitHook> collectContextHooks(
        @Nullable BatchContext @Nullable [] activeContexts,
        List<ActiveTaskHandle<T>> succeededHandles
    ) {
        if (activeContexts == null || succeededHandles.isEmpty()) {
            return List.of();
        }
        List<Task<?>> view = Collections.unmodifiableList(succeededHandles);
        List<CommitHook> hooks = null;
        for (BatchContext ctx : activeContexts) {
            if (ctx == null) {
                continue;
            }
            CommitHook hook = ctx.onCommit(view);
            if (hook != null) {
                if (hooks == null) {
                    hooks = new ArrayList<>(activeContexts.length);
                }
                hooks.add(hook);
            }
        }
        return hooks != null ? hooks : List.of();
    }

    /** Commits an all-succeeded batch without hooks or staged pushes, claiming nothing. Allowed while draining. */
    private CommitResult completeOnly(List<PostgresProtocol.ClaimedRow> rows) {
        return commitInTransaction(
            rows, rows, List.of(), false, List.of(), List.of(), List.of(), List.of(), List.of(), List.of(), List.of(), 0);
    }

    /**
     * {@link #completeAndClaim}, or only the completion when shutdown starts before it got through. Claiming is
     * refused while the engine drains, also between two attempts after a transient error, but the tasks have
     * already run: a graceful shutdown must record that, or they run again elsewhere.
     */
    private CommitResult completeAndClaimOrComplete(List<PostgresProtocol.ClaimedRow> rows, int claimLimit) {
        try {
            return completeAndClaim(rows, claimLimit);
        } catch (VardeException e) {
            boolean drainingOnly = worker.isStopping()
                && !engine.healthReporter.isFenced()
                && !engine.closed.get()
                && !EngineSupport.isFencedSqlError(e);
            if (!drainingOnly) {
                throw e;
            }
            VardeEngine.log.debug("Draining topic {}: completing {} task(s) without claiming more ({})",
                worker.topicName, rows.size(), e.getMessage());
            return completeOnly(rows);
        }
    }

    /** E1: all-succeeded batch with no hooks or staged pushes -> complete_and_claim in one round trip. */
    private CommitResult completeAndClaim(List<PostgresProtocol.ClaimedRow> succeeded, int claimLimit) {
        long[] ids = new long[succeeded.size()];
        int[] claims = new int[succeeded.size()];
        for (int i = 0; i < succeeded.size(); i++) {
            PostgresProtocol.ClaimedRow row = succeeded.get(i);
            ids[i] = row.taskId();
            claims[i] = row.claimToken();
        }
        try {
            if (engine.protocol.isFifoHint(worker.topicId)) {
                // One atomic statement (zero writes when fenced): auto-commit, no COMMIT round trip
                Optional<List<PostgresProtocol.ClaimedRow>> next = engine.tx.inAutoCommitRetrying(engine.dataSource, false, conn ->
                    Optional.ofNullable(engine.protocol.completeAndClaimFifoSingleStatement(
                        conn, engine.nodeId.get(), ids, claims, worker.topicId, claimLimit, worker.synchronousCommit)));
                if (next.isEmpty()) {
                    // Completed, but the topic is no longer FIFO: the worker loop claims next
                    return CommitResult.committed(NextBatch.NONE, Outcomes.NONE);
                }
                return prefetched(next.get(), Outcomes.NONE);
            }
            int nextShard = worker.shardCursor.getAndIncrement() & 63;
            if (!engine.protocol.recordSucceededHint(worker.topicId)) {
                Optional<List<PostgresProtocol.ClaimedRow>> singularNext = engine.tx.inAutoCommitRetrying(engine.dataSource, false, conn ->
                    Optional.ofNullable(engine.protocol.completeAndClaimSingularSingleStatement(
                        conn, engine.nodeId.get(), ids, claims, worker.topicId, claimLimit, nextShard, worker.synchronousCommit)));
                if (singularNext.isPresent()) {
                    List<PostgresProtocol.ClaimedRow> claimed = singularNext.get();
                    // Empty means those 4 shards ran dry (or pause); return NextBatch.NONE so
                    // the worker sweeps remaining/other shards before idling rather than marking drained.
                    return claimed.isEmpty()
                        ? CommitResult.committed(NextBatch.NONE, Outcomes.NONE)
                        : prefetched(claimed, Outcomes.NONE);
                }
            }
            // The topic keeps succeeded outcomes: complete here, and the worker loop claims next
            List<PostgresProtocol.ClaimedRow> prefetchedRows = engine.tx.inTransactionRetrying(
                engine.dataSource, false, worker.synchronousCommit, conn ->
                    engine.protocol.completeAndClaim(conn, engine.nodeId.get(), ids, claims, worker.topicId, claimLimit));
            return prefetched(prefetchedRows, Outcomes.NONE);
        } catch (VardeException e) {
            if (EngineSupport.isFencedSqlError(e)) {
                VardeEngine.log.warn("Completion fenced on topic {} — complete_and_claim made no changes", worker.topicName);
            }
            throw e;
        }
    }

    private CommitResult prefetched(List<PostgresProtocol.ClaimedRow> rows, Outcomes outcomes) {
        worker.trackClaimed(rows);
        worker.prefetchedClaims.addAndGet(rows.size());
        // A transaction only claims FIFO tasks (see TaskCompleter#completeAndClaim): for the other orderings empty
        // says nothing about the queue
        boolean drained = rows.isEmpty() && engine.protocol.isFifoHint(worker.topicId);
        return CommitResult.committed(new NextBatch(rows, drained), outcomes);
    }

    /**
     * The general completion transaction: every decision, commit hook and staged push in one
     * transaction. When {@code prefetchLimit > 0} the successes are completed with
     * {@code complete_and_claim}, which claims the next batch in the same statement.
     */
    private CommitResult commitInTransaction(
        List<PostgresProtocol.ClaimedRow> rows,
        List<PostgresProtocol.ClaimedRow> succeeded,
        List<@Nullable String> succeededDetails,
        boolean hasSucceededDetail,
        List<ActiveTaskHandle<T>> succeededHandles,
        List<CommitHook> contextHooks,
        List<PostgresProtocol.ClaimedRow> cancelled,
        List<FilteredItem> filtered,
        List<FailedItem> failed,
        List<LaterItem> later,
        List<SuspendItem> suspended,
        int prefetchLimit
    ) {
        // Snapshot each handle's handler-staged push count so pushes staged inside CommitHooks are
        // committed in the same tx and cleanly discarded if the tx retries or falls back per-task.
        int[] baseStagedCounts = new int[succeededHandles.size()];
        for (int i = 0; i < succeededHandles.size(); i++) {
            baseStagedCounts[i] = succeededHandles.get(i).stagedPushCount();
        }

        // General atomic completion transaction (allowed during graceful drain H3!)
        List<PushPath.PushOutcome> committedPushes = new ArrayList<>();
        Outcomes outcomes = new Outcomes();
        Map<Long, Long> batchOf = batchMembers(rows);
        Set<Integer> batchWoken = batchOf.isEmpty() ? Set.of() : new HashSet<>();
        boolean txCommitted = false;
        AtomicReference<List<PostgresProtocol.ClaimedRow>> prefetchHolder = new AtomicReference<>(List.of());
        try {
            engine.tx.inTransactionVoidRetrying(engine.dataSource, true, worker.synchronousCommit, conn -> {
                committedPushes.clear();
                outcomes.clear();
                if (!batchOf.isEmpty()) {
                    batchWoken.clear();
                }
                prefetchHolder.set(List.of());
                for (int i = 0; i < succeededHandles.size(); i++) {
                    succeededHandles.get(i).truncateStaged(baseStagedCounts[i]);
                }
                if (!succeeded.isEmpty()) {
                    long[] ids = new long[succeeded.size()];
                    int[] claims = new int[succeeded.size()];
                    for (int i = 0; i < succeeded.size(); i++) {
                        PostgresProtocol.ClaimedRow row = succeeded.get(i);
                        ids[i] = row.taskId();
                        claims[i] = row.claimToken();
                    }
                    if (prefetchLimit > 0) {
                        // Throws SQLSTATE_FENCED (with zero changes) unless every task is still ours
                        prefetchHolder.set(engine.protocol.completeAndClaim(
                            conn, engine.nodeId.get(), ids, claims, worker.topicId, prefetchLimit));
                    } else if (hasSucceededDetail) {
                        @Nullable String[] details = succeededDetails.toArray(new @Nullable String[0]);
                        int completed = engine.protocol.completeBatchWithDetail(
                            conn, engine.nodeId.get(), ids, claims, details);
                        if (completed < succeeded.size()) {
                            throw new SQLException("Fenced completion on topic " + worker.topicName, PostgresProtocol.SQLSTATE_FENCED);
                        }
                    } else {
                        int completed = engine.protocol.completeBatch(conn, engine.nodeId.get(), worker.topicId, ids, claims);
                        if (completed < succeeded.size()) {
                            throw new SQLException("Fenced completion on topic " + worker.topicName, PostgresProtocol.SQLSTATE_FENCED);
                        }
                    }
                    java.sql.Connection hookConn = SchemaJdbc.unwrap(conn);
                    for (ActiveTaskHandle<T> h : succeededHandles) {
                        for (CommitHook hook : h.commitHooks()) {
                            TopicScope.run(engine, h, () -> TopicScope.callWithoutStaging(IN_COMMIT_HOOK, () -> {
                                hook.onCommit(hookConn);
                                return null;
                            }));
                        }
                    }
                    for (CommitHook hook : contextHooks) {
                        hook.onCommit(hookConn);
                    }
                    engine.pushes.pushStagedBatched(conn, succeededHandles, committedPushes);
                }

                if (!cancelled.isEmpty()) {
                    long[] ids = new long[cancelled.size()];
                    int[] claims = new int[cancelled.size()];
                    for (int i = 0; i < cancelled.size(); i++) {
                        ids[i] = cancelled.get(i).taskId();
                        claims[i] = cancelled.get(i).claimToken();
                    }
                    outcomes.markFenced(ids, engine.protocol.cancelActiveBatchDetailed(conn, engine.nodeId.get(), ids, claims));
                }

                if (!filtered.isEmpty()) {
                    int n = filtered.size();
                    long[] ids = new long[n];
                    int[] claims = new int[n];
                    String[] reasons = new String[n];
                    for (int i = 0; i < n; i++) {
                        FilteredItem f = filtered.get(i);
                        ids[i] = f.taskId();
                        claims[i] = f.claimToken();
                        reasons[i] = f.reason();
                    }
                    outcomes.markFenced(ids, engine.protocol.filterBatchDetailed(conn, engine.nodeId.get(), ids, claims, reasons));
                }

                if (!failed.isEmpty()) {
                    int n = failed.size();
                    long[] ids = new long[n];
                    int[] claims = new int[n];
                    short[] kinds = new short[n];
                    String[] errs = new String[n];
                    @Nullable Long[] retryMs = new @Nullable Long[n];
                    for (int i = 0; i < n; i++) {
                        FailedItem f = failed.get(i);
                        ids[i] = f.taskId();
                        claims[i] = f.claimToken();
                        kinds[i] = f.kind();
                        errs[i] = f.error();
                        retryMs[i] = f.retryInMs();
                    }
                    for (PostgresProtocol.FailOutcome fo
                            : engine.protocol.failBatchDetailed(conn, engine.nodeId.get(), ids, claims, kinds, errs, retryMs)) {
                        outcomes.failed.put(fo.taskId(), fo);
                    }
                }

                if (!later.isEmpty()) {
                    int n = later.size();
                    long[] ids = new long[n];
                    int[] claims = new int[n];
                    long[] delayMicros = new long[n];
                    for (int i = 0; i < n; i++) {
                        LaterItem l = later.get(i);
                        ids[i] = l.taskId();
                        claims[i] = l.claimToken();
                        delayMicros[i] = PushPath.durationToMicros(l.delay());
                    }
                    // run_at = DB now + delay, computed in the UPDATE itself (no SELECT now() round trip)
                    outcomes.markMoved(ids, engine.protocol.laterBatchDetailed(conn, engine.nodeId.get(), ids, claims, delayMicros));
                }

                if (!suspended.isEmpty()) {
                    int n = suspended.size();
                    long[] ids = new long[n];
                    int[] claims = new int[n];
                    @Nullable String[] reasons = new @Nullable String[n];
                    for (int i = 0; i < n; i++) {
                        SuspendItem s = suspended.get(i);
                        ids[i] = s.taskId();
                        claims[i] = s.claimToken();
                        reasons[i] = s.reason();
                    }
                    outcomes.markMoved(ids, engine.protocol.suspendBatchDetailed(conn, engine.nodeId.get(), ids, claims, reasons));
                }

                if (!batchOf.isEmpty()) {
                    // After the follow-ups above joined their batches, so a sealed batch cannot complete without them
                    batchWoken.addAll(engine.protocol.batchStore().applyDeltas(conn,
                        batchDeltas(batchOf, succeeded, cancelled, filtered, failed, later, suspended, outcomes)));
                }

                BiPredicate<String, List<Long>> lose = engine.testLoseCommit.get();
                if (lose != null) {
                    List<Long> batchIds = new ArrayList<>(rows.size());
                    for (PostgresProtocol.ClaimedRow row : rows) {
                        batchIds.add(row.taskId());
                    }
                    if (lose.test(worker.topicName, batchIds)) {
                        throw new SimulatedCrashRollback();
                    }
                }
            });
            txCommitted = true;
        } catch (SimulatedCrashRollback _) {
            // Completion tx rolled back (losing CommitHooks + staged pushes); hand tasks back uncounted for immediate redelivery
            requeueUncountedImmediately(rows);
            engine.wakeTopic(worker.topicId);
            return CommitResult.ROLLED_BACK;
        } finally {
            if (!txCommitted) {
                for (int i = 0; i < succeededHandles.size(); i++) {
                    succeededHandles.get(i).truncateStaged(baseStagedCounts[i]);
                }
            }
        }

        for (ActiveTaskHandle<T> h : succeededHandles) {
            h.closeStagedPushes(null);
        }

        for (PushPath.PushOutcome pushed : committedPushes) {
            engine.pushes.announceCommitted(pushed);
        }
        if (!batchWoken.isEmpty()) {
            // onComplete tasks of the batches this commit completed
            engine.announceTopics(batchWoken);
        }

        Housekeeper.NextDue nextDue = nextDue(outcomes, later);
        if (nextDue != null) {
            engine.wakeHousekeeperFor(nextDue);
        }
        if (prefetchLimit > 0) {
            return prefetched(prefetchHolder.get(), outcomes);
        }
        return CommitResult.committed(NextBatch.NONE, outcomes);
    }

    /** Task id to batch id for the batch members among {@code rows}; empty (and allocation-free) when there are none. */
    private static Map<Long, Long> batchMembers(List<PostgresProtocol.ClaimedRow> rows) {
        Map<Long, Long> out = null;
        for (PostgresProtocol.ClaimedRow row : rows) {
            Long batchId = row.batchId();
            if (batchId != null) {
                if (out == null) {
                    out = new HashMap<>();
                }
                out.put(row.taskId(), batchId);
            }
        }
        return out != null ? out : Map.of();
    }

    /**
     * How the batch members of this commit ended, per batch, from what Postgres did: a fenced task changed nothing,
     * a failure counts only once it is a dead letter (or a pending cancel ended it), and a postponed or suspended
     * task only when a pending cancel ended it.
     */
    private static Map<Long, BatchStore.Delta> batchDeltas(
        Map<Long, Long> batchOf,
        List<PostgresProtocol.ClaimedRow> succeeded,
        List<PostgresProtocol.ClaimedRow> cancelled,
        List<FilteredItem> filtered,
        List<FailedItem> failed,
        List<LaterItem> later,
        List<SuspendItem> suspended,
        Outcomes outcomes
    ) {
        Map<Long, BatchStore.Delta> deltas = new HashMap<>();
        for (PostgresProtocol.ClaimedRow row : succeeded) {
            Long batchId = batchOf.get(row.taskId());
            if (batchId != null) {
                deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).succeeded++;
            }
        }
        for (PostgresProtocol.ClaimedRow row : cancelled) {
            Long batchId = batchOf.get(row.taskId());
            if (batchId != null && !outcomes.fenced.contains(row.taskId())) {
                deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).cancelled++;
            }
        }
        for (FilteredItem f : filtered) {
            Long batchId = batchOf.get(f.taskId());
            if (batchId != null && !outcomes.fenced.contains(f.taskId())) {
                deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).filtered++;
            }
        }
        for (FailedItem f : failed) {
            Long batchId = batchOf.get(f.taskId());
            PostgresProtocol.FailOutcome fo = outcomes.failed.get(f.taskId());
            if (batchId != null && fo != null) {
                if (fo.dead()) {
                    deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).dead++;
                } else if (fo.cancelled()) {
                    deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).cancelled++;
                }
            }
        }
        for (LaterItem l : later) {
            Long batchId = batchOf.get(l.taskId());
            if (batchId != null && outcomes.cancelHonored.contains(l.taskId())) {
                deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).cancelled++;
            }
        }
        for (SuspendItem s : suspended) {
            Long batchId = batchOf.get(s.taskId());
            if (batchId != null && outcomes.cancelHonored.contains(s.taskId())) {
                deltas.computeIfAbsent(batchId, _ -> new BatchStore.Delta()).cancelled++;
            }
        }
        return deltas;
    }

    /** When the first task this commit sent back to the queue is due; null when it sent none. */
    private static Housekeeper.@Nullable NextDue nextDue(Outcomes outcomes, List<LaterItem> later) {
        Housekeeper.NextDue due = null;
        for (PostgresProtocol.FailOutcome fo : outcomes.failed.values()) {
            if (fo.nextRun() != null) {
                due = Housekeeper.NextDue.earliest(due, Housekeeper.NextDue.at(fo.nextRun()));
            }
        }
        for (LaterItem l : later) {
            due = Housekeeper.NextDue.earliest(due, Housekeeper.NextDue.after(PushPath.durationToMicros(l.delay())));
        }
        return due;
    }

    private void recordHealthOutcomes(
        List<PostgresProtocol.ClaimedRow> rows,
        Decision[] decisions,
        CommitResult result
    ) {
        TopicHealthWindow window = worker.healthWindow;
        if (window == null || result.rolledBack()) {
            return;
        }
        Outcomes outcomes = result.outcomes();
        long succeeded = 0L;
        long failed = 0L;
        for (int i = 0; i < rows.size(); i++) {
            long taskId = rows.get(i).taskId();
            if (outcomes.fenced.contains(taskId) || outcomes.cancelHonored.contains(taskId)) {
                continue;
            }
            Decision d = decisions[i] != null ? decisions[i] : EngineSupport.MISSING_DECISION;
            switch (d) {
                case Decision.Success _ -> succeeded++;
                case Decision.Retry r -> {
                    PostgresProtocol.FailOutcome fo = outcomes.failed.get(taskId);
                    if (fo != null && !fo.cancelled() && (r.counted() || fo.dead())) {
                        failed++;
                    }
                }
                case Decision.DeadLetter _ -> {
                    PostgresProtocol.FailOutcome fo = outcomes.failed.get(taskId);
                    if (fo != null && !fo.cancelled()) {
                        failed++;
                    }
                }
                default -> {}
            }
        }
        if (succeeded > 0 || failed > 0) {
            window.record(engine.engineNow(), succeeded, failed);
        }
    }

    private static @Nullable String outcomeStep(@Nullable ActiveTaskHandle<?> handle) {
        return handle != null ? handle.outcomeStep() : null;
    }

    void emitOutcomes(
        List<PostgresProtocol.ClaimedRow> rows,
        @Nullable ActiveTaskHandle<T>[] handles,
        Decision[] decisions,
        Map<Long, TaskEvent.Run> runs,
        long @Nullable [] durationNanos,
        Duration commitDuration,
        CommitResult result
    ) {
        if (runs.isEmpty()) {
            return;
        }
        if (result.rolledBack()) {
            emitLost(rows, 0, decisions, runs, durationNanos, commitDuration,
                new VardeException("Completion transaction rolled back"));
            return;
        }
        for (int i = 0; i < rows.size(); i++) {
            PostgresProtocol.ClaimedRow row = rows.get(i);
            TaskEvent.Run run = runs.get(row.taskId());
            if (run == null) {
                continue;
            }
            Decision d = decisions[i] != null ? decisions[i] : EngineSupport.MISSING_DECISION;
            Duration handler = durationNanos != null ? Duration.ofNanos(durationNanos[i]) : Duration.ZERO;
            String step = outcomeStep(handles[i]);
            Outcomes outcomes = result.outcomes();
            if (outcomes.fenced.contains(row.taskId())) {
                engine.emit(lost(run, handler, commitDuration, d));
                continue;
            }
            PostgresProtocol.FailOutcome fo = outcomes.failed.get(row.taskId());
            if (outcomes.cancelHonored.contains(row.taskId()) || (fo != null && fo.cancelled())) {
                // A cancel request was pending, so the task ended here instead of going back to the queue
                engine.emit(new TaskEvent.Cancelled(run, handler, commitDuration));
                continue;
            }
            TaskEvent event = switch (d) {
                case Decision.Success s -> new TaskEvent.Completed(run, handler, commitDuration, s.detail());
                case Decision.Cancelled _ -> new TaskEvent.Cancelled(run, handler, commitDuration);
                case Decision.Filtered f -> new TaskEvent.Filtered(run, handler, commitDuration, f.reason(), step);
                case Decision.Later l -> new TaskEvent.Later(run, handler, commitDuration, EngineSupport.clampDelay(l.delay()), step);
                case Decision.Suspend s -> new TaskEvent.Suspended(run, handler, commitDuration, s.reason(), step);
                case Decision.Retry r -> fo == null
                    ? lost(run, handler, commitDuration, d)
                    : fo.dead()
                        ? new TaskEvent.DeadLettered(run, handler, commitDuration, r.cause(), true, step)
                        : new TaskEvent.Retried(run, handler, commitDuration, r.cause(), r.counted(), fo.nextRun(), step);
                case Decision.DeadLetter dl -> fo == null
                    ? lost(run, handler, commitDuration, d)
                    : new TaskEvent.DeadLettered(run, handler, commitDuration, dl.cause(), false, step);
            };
            engine.emit(event);
        }
    }

    static TaskEvent.LostClaim lost(TaskEvent.Run run, Duration handler, Duration commit, Decision intended) {
        return new TaskEvent.LostClaim(run, handler, commit, intended,
            new VardeException("Claim fenced: task " + run.taskId() + " is no longer owned by this node"));
    }

    void emitLost(
        List<PostgresProtocol.ClaimedRow> rows,
        int fromIndex,
        Decision[] decisions,
        Map<Long, TaskEvent.Run> runs,
        long @Nullable [] durationNanos,
        Duration commitDuration,
        Throwable cause
    ) {
        if (runs.isEmpty()) {
            return;
        }
        for (int i = fromIndex; i < rows.size(); i++) {
            PostgresProtocol.ClaimedRow row = rows.get(i);
            TaskEvent.Run run = runs.get(row.taskId());
            if (run != null) {
                Duration handler = durationNanos != null ? Duration.ofNanos(durationNanos[i]) : Duration.ZERO;
                Decision d = decisions[i] != null ? decisions[i] : EngineSupport.MISSING_DECISION;
                engine.emit(new TaskEvent.LostClaim(run, handler, commitDuration, d, cause));
            }
        }
    }

    void requeueUncountedImmediately(List<PostgresProtocol.ClaimedRow> rows) {
        int n = rows.size();
        long[] ids = new long[n];
        int[] claims = new int[n];
        short[] kinds = new short[n];
        String[] errs = new String[n];
        @Nullable Long[] retryMs = new @Nullable Long[n];
        for (int i = 0; i < n; i++) {
            PostgresProtocol.ClaimedRow r = rows.get(i);
            ids[i] = r.taskId();
            claims[i] = r.claimToken();
            kinds[i] = 1; // uncounted
            errs[i] = "Simulated pre-commit crash for deliverTwice";
            retryMs[i] = 0L;
        }
        engine.tx.inTransactionVoidRetrying(engine.dataSource, true, conn ->
            engine.protocol.failBatch(conn, engine.nodeId.get(), ids, claims, kinds, errs, retryMs));
    }

    record FailedItem(long taskId, int claimToken, short kind, String error, @Nullable Long retryInMs) {}

    record LaterItem(long taskId, int claimToken, Duration delay) {}

    record SuspendItem(long taskId, int claimToken, @Nullable String reason) {}

    record FilteredItem(long taskId, int claimToken, String reason) {}

    /**
     * Where Postgres did something else than the handler decided. {@code failed} holds the outcome of every
     * failure it recorded (a failed row missing from the map was fenced), {@code fenced} the cancelled,
     * filtered, postponed and suspended tasks that were no longer this node's, and {@code cancelHonored} the
     * postponed and suspended tasks that a pending cancel request ended.
     */
    static final class Outcomes {
        static final Outcomes NONE = new Outcomes();

        final Map<Long, PostgresProtocol.FailOutcome> failed = new HashMap<>();
        final Set<Long> fenced = new HashSet<>();
        final Set<Long> cancelHonored = new HashSet<>();

        void clear() {
            failed.clear();
            fenced.clear();
            cancelHonored.clear();
        }

        void markFenced(long[] taskIds, Set<Long> matched) {
            if (matched.size() < taskIds.length) {
                for (long id : taskIds) {
                    if (!matched.contains(id)) {
                        fenced.add(id);
                    }
                }
            }
        }

        void markMoved(long[] taskIds, TaskFailer.Moved moved) {
            cancelHonored.addAll(moved.cancelled());
            if (moved.count() < taskIds.length) {
                for (long id : taskIds) {
                    if (!moved.applied().contains(id) && !moved.cancelled().contains(id)) {
                        fenced.add(id);
                    }
                }
            }
        }
    }

    /**
     * Result of one completion transaction: the prefetched next batch, whether the transaction was
     * rolled back (test crash simulation), and what Postgres decided per task.
     */
    record CommitResult(NextBatch next, boolean rolledBack, Outcomes outcomes) {
        static final CommitResult ROLLED_BACK = new CommitResult(NextBatch.NONE, true, Outcomes.NONE);

        static CommitResult committed(NextBatch next, Outcomes outcomes) {
            return new CommitResult(next, false, outcomes);
        }
    }

    /**
     * The batch prefetched while committing the previous one. {@code drained} means a claim actually ran
     * (E1) and found nothing, so the worker may go idle without claiming again.
     */
    record NextBatch(List<PostgresProtocol.ClaimedRow> rows, boolean drained) {
        static final NextBatch NONE = new NextBatch(List.of(), false);
    }

    static final class SimulatedCrashRollback extends RuntimeException {
        SimulatedCrashRollback() {
            super(null, null, true, false);
        }
    }
}
