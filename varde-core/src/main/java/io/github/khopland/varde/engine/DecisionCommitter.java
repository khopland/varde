package io.github.khopland.varde.engine;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

final class DecisionCommitter<T> {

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
        List<ActiveTaskHandle<T>> handles,
        Map<Long, Decision> decisions,
        int claimLimit,
        Map<Long, TaskEvent.Run> runs,
        Map<Long, Duration> durations
    ) {
        long commitStart = System.nanoTime();
        try {
            CommitResult result = commitDecisions(rows, handles, decisions, claimLimit);
            emitOutcomes(rows, decisions, runs, durations, EngineSupport.sinceNanos(commitStart), result);
            return result.next();
        } catch (RuntimeException e) {
            if (rows.size() <= 1 || engine.healthReporter.isFenced() || engine.closed.get()) {
                emitLost(rows, decisions, runs, durations, EngineSupport.sinceNanos(commitStart), e);
                throw e;
            }
            // H1: Isolate per-task commits so one fenced task or bad CommitHook never strands healthy siblings!
            VardeEngine.log.warn("Batch commit failed on topic {} ({}); retrying {} tasks individually",
                worker.topicRef.name(), e.getMessage(), rows.size());
            Map<Long, ActiveTaskHandle<T>> handleById = new LinkedHashMap<>(handles.size());
            for (ActiveTaskHandle<T> h : handles) {
                handleById.put(h.id(), h);
            }
            for (int i = 0; i < rows.size(); i++) {
                PostgresProtocol.ClaimedRow row = rows.get(i);
                if (engine.healthReporter.isFenced() || engine.closed.get()) {
                    emitLost(rows.subList(i, rows.size()), decisions, runs, durations, Duration.ZERO,
                        new VardeException("Engine fenced or closed before the decision was committed", e));
                    break;
                }
                ActiveTaskHandle<T> h = handleById.get(row.taskId());
                List<ActiveTaskHandle<T>> singleHandle = h != null ? List.of(h) : List.of();
                long singleStart = System.nanoTime();
                try {
                    CommitResult single = commitDecisions(List.of(row), singleHandle, decisions, 0);
                    emitOutcomes(List.of(row), decisions, runs, durations, EngineSupport.sinceNanos(singleStart), single);
                } catch (RuntimeException singleErr) {
                    VardeEngine.log.warn("Failed to commit task {} on topic {}: {}",
                        row.taskId(), worker.topicRef.name(), singleErr.getMessage());
                    emitLost(List.of(row), decisions, runs, durations, EngineSupport.sinceNanos(singleStart), singleErr);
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
     *       a single auto-committed statement for FIFO topics;</li>
     *   <li>FIFO topics with commit hooks, staged pushes or other non-failure decisions: the completion
     *       transaction completes the successes with {@code complete_and_claim}, so the claim rides on a
     *       statement it runs anyway and commits (or rolls back) with the hooks and pushes.</li>
     * </ul>
     */
    CommitResult commitDecisions(
        List<PostgresProtocol.ClaimedRow> rows,
        List<ActiveTaskHandle<T>> handles,
        Map<Long, Decision> decisions,
        int claimLimit
    ) {
        List<PostgresProtocol.ClaimedRow> succeeded = new ArrayList<>();
        List<ActiveTaskHandle<T>> succeededHandles = new ArrayList<>();
        List<PostgresProtocol.ClaimedRow> cancelled = new ArrayList<>();
        List<FilteredItem> filtered = new ArrayList<>();
        boolean hasHooks = false;
        boolean hasStagedPushes = false;
        List<FailedItem> failed = new ArrayList<>();
        List<LaterItem> later = new ArrayList<>();

        Map<Long, ActiveTaskHandle<T>> handleById = new LinkedHashMap<>(handles.size());
        for (ActiveTaskHandle<T> h : handles) {
            handleById.put(h.id(), h);
        }

        Decision missingFallback = Decision.retryUncounted(Duration.ZERO, new VardeException("Missing handler decision"));
        for (PostgresProtocol.ClaimedRow row : rows) {
            Decision d = decisions.getOrDefault(row.taskId(), missingFallback);
            switch (d) {
                case Decision.Success _ -> {
                    succeeded.add(row);
                    ActiveTaskHandle<T> h = handleById.get(row.taskId());
                    if (h != null) {
                        succeededHandles.add(h);
                        if (!h.commitHooks().isEmpty()) {
                            hasHooks = true;
                        }
                        if (!h.stagedPushes().isEmpty() || !h.stagedBatches().isEmpty()) {
                            hasStagedPushes = true;
                        }
                    }
                }
                case Decision.Cancelled _ -> cancelled.add(row);
                case Decision.Filtered f -> filtered.add(new FilteredItem(row.taskId(), row.claimToken(), EngineSupport.formatReason(f.reason())));
                case Decision.Retry r -> failed.add(new FailedItem(
                    row.taskId(),
                    row.claimToken(),
                    (short) (r.counted() ? 0 : 1),
                    EngineSupport.formatError(r.cause()),
                    r.retryAfter() != null ? EngineSupport.clampDelay(r.retryAfter()).toMillis() : null
                ));
                case Decision.DeadLetter dl -> failed.add(new FailedItem(
                    row.taskId(),
                    row.claimToken(),
                    (short) 2,
                    EngineSupport.formatError(dl.cause()),
                    null
                ));
                case Decision.Later l -> later.add(new LaterItem(row.taskId(), row.claimToken(), EngineSupport.clampDelay(l.delay())));
            }
        }

        // Prefetch: claim the next batch in the completion's own round trip / transaction instead of a
        // separate claim transaction. Allowed when nothing failed (failures back off; an outage should not
        // keep claiming in a tight loop) and the topic is free to claim. Claim gates are asked exactly as
        // the worker loop asks them, so rate limits, NodeTaskLimit permits and circuit breakers still apply.
        // E1 proper: everything succeeded and nothing runs inside the transaction -> one statement.
        boolean e1 = !rows.isEmpty() && succeeded.size() == rows.size() && !hasHooks && !hasStagedPushes;
        // Fused: the completion transaction completes with complete_and_claim instead of a plain
        // completion, then runs hooks, staged pushes and the other decisions; the claim costs no extra
        // round trip. FIFO only, so no SINGULAR shard lock is held while user hooks run.
        boolean fused = !e1 && !succeeded.isEmpty() && engine.protocol.isFifoHint(worker.topicId);
        TopicWorker<T>.GateGrant grant = null;
        int prefetchLimit = 0;
        if (claimLimit > 0
            && (e1 || fused)
            && failed.isEmpty()
            && engine.testLoseCommit.get() == null
            && !engine.isTopicHeld(worker.topicRef.name())
            && !engine.draining.get()
            && !engine.closed.get()
            && !engine.healthReporter.isFenced()) {
            if (worker.claimGates.isEmpty()) {
                prefetchLimit = claimLimit;
            } else {
                TopicWorker<T>.GateGrant g = worker.acquireGates(claimLimit);
                if (g.deferDelay() == null) {
                    grant = g;
                    prefetchLimit = g.limit();
                }
            }
        }
        int prefetchedCount = 0;
        try {
            CommitResult result = prefetchLimit > 0 && e1
                ? completeAndClaim(succeeded, prefetchLimit)
                : commitInTransaction(rows, succeeded, succeededHandles, cancelled, filtered, failed, later, prefetchLimit);
            prefetchedCount = result.next().rows().size();
            return result;
        } finally {
            if (grant != null) {
                grant.release(prefetchedCount);
            }
        }
    }

    /** E1: all-succeeded batch with no hooks or staged pushes -> complete_and_claim in one round trip. */
    private CommitResult completeAndClaim(List<PostgresProtocol.ClaimedRow> succeeded, int claimLimit) {
        long[] ids = new long[succeeded.size()];
        int[] claims = new int[succeeded.size()];
        for (int i = 0; i < succeeded.size(); i++) {
            ids[i] = succeeded.get(i).taskId();
            claims[i] = succeeded.get(i).claimToken();
        }
        try {
            if (engine.protocol.isFifoHint(worker.topicId)) {
                // One atomic statement (zero writes when fenced): auto-commit, no COMMIT round trip
                Optional<List<PostgresProtocol.ClaimedRow>> next = engine.tx.inAutoCommitRetrying(engine.dataSource, false, conn ->
                    Optional.ofNullable(engine.protocol.completeAndClaimFifoSingleStatement(
                        conn, engine.nodeId.get(), ids, claims, worker.topicId, claimLimit)));
                if (next.isEmpty()) {
                    // Completed, but the topic is SINGULAR: the worker loop claims in a transaction
                    return CommitResult.committed(NextBatch.NONE, Map.of());
                }
                return prefetched(next.get(), Map.of());
            }
            int nextShard = worker.shardCursor.getAndIncrement() & 63;
            List<PostgresProtocol.ClaimedRow> prefetchedRows = engine.tx.inTransactionRetrying(engine.dataSource, false, conn ->
                engine.protocol.completeAndClaim(conn, engine.nodeId.get(), ids, claims, worker.topicId, claimLimit, nextShard));
            return prefetched(prefetchedRows, Map.of());
        } catch (VardeException e) {
            if (EngineSupport.isFencedSqlError(e)) {
                VardeEngine.log.warn("Completion fenced on topic {} — complete_and_claim made no changes", worker.topicRef.name());
            }
            throw e;
        }
    }

    private CommitResult prefetched(List<PostgresProtocol.ClaimedRow> rows, Map<Long, PostgresProtocol.FailOutcome> failOutcomes) {
        worker.trackClaimed(rows);
        worker.prefetchedClaims.addAndGet(rows.size());
        return CommitResult.committed(new NextBatch(rows, rows.isEmpty()), failOutcomes);
    }

    /**
     * The general completion transaction: every decision, commit hook and staged push in one
     * transaction. When {@code prefetchLimit > 0} the successes are completed with
     * {@code complete_and_claim}, which claims the next batch in the same statement.
     */
    private CommitResult commitInTransaction(
        List<PostgresProtocol.ClaimedRow> rows,
        List<PostgresProtocol.ClaimedRow> succeeded,
        List<ActiveTaskHandle<T>> succeededHandles,
        List<PostgresProtocol.ClaimedRow> cancelled,
        List<FilteredItem> filtered,
        List<FailedItem> failed,
        List<LaterItem> later,
        int prefetchLimit
    ) {
        // Snapshot each handle's handler-staged push count so pushes staged inside CommitHooks are
        // committed in the same tx and cleanly discarded if the tx retries or falls back per-task.
        PushPath.StagedMark[] baseStagedCounts = new PushPath.StagedMark[succeededHandles.size()];
        for (int i = 0; i < succeededHandles.size(); i++) {
            baseStagedCounts[i] = succeededHandles.get(i).stagedMark();
        }

        // General atomic completion transaction (allowed during graceful drain H3!)
        List<PushPath.PushOutcome> committedPushes = new ArrayList<>();
        Map<Long, PostgresProtocol.FailOutcome> failOutcomes = new HashMap<>();
        boolean txCommitted = false;
        AtomicReference<List<PostgresProtocol.ClaimedRow>> prefetchHolder = new AtomicReference<>(List.of());
        try {
            engine.tx.inTransactionVoidRetrying(engine.dataSource, true, conn -> {
                committedPushes.clear();
                failOutcomes.clear();
                prefetchHolder.set(List.of());
                for (int i = 0; i < succeededHandles.size(); i++) {
                    succeededHandles.get(i).truncateStaged(baseStagedCounts[i]);
                }
                if (!succeeded.isEmpty()) {
                    long[] ids = new long[succeeded.size()];
                    int[] claims = new int[succeeded.size()];
                    for (int i = 0; i < succeeded.size(); i++) {
                        ids[i] = succeeded.get(i).taskId();
                        claims[i] = succeeded.get(i).claimToken();
                    }
                    if (prefetchLimit > 0) {
                        // Throws SQLSTATE_FENCED (with zero changes) unless every task is still ours
                        int nextShard = worker.shardCursor.getAndIncrement() & 63;
                        prefetchHolder.set(engine.protocol.completeAndClaim(
                            conn, engine.nodeId.get(), ids, claims, worker.topicId, prefetchLimit, nextShard));
                    } else {
                        int completed = engine.protocol.completeBatch(conn, engine.nodeId.get(), ids, claims);
                        if (completed < succeeded.size()) {
                            throw new SQLException("Fenced completion on topic " + worker.topicRef.name(), PostgresProtocol.SQLSTATE_FENCED);
                        }
                    }
                    java.sql.Connection hookConn = SchemaJdbc.unwrap(conn);
                    for (ActiveTaskHandle<T> h : succeededHandles) {
                        for (CommitHook hook : h.commitHooks()) {
                            hook.onCommit(hookConn);
                        }
                    }
                    engine.pushes.pushStagedBatched(conn, succeededHandles, committedPushes);
                    engine.pushes.pushStagedBatches(conn, succeededHandles, committedPushes);
                }

                if (!cancelled.isEmpty()) {
                    long[] ids = new long[cancelled.size()];
                    int[] claims = new int[cancelled.size()];
                    for (int i = 0; i < cancelled.size(); i++) {
                        ids[i] = cancelled.get(i).taskId();
                        claims[i] = cancelled.get(i).claimToken();
                    }
                    engine.protocol.cancelActiveBatch(conn, engine.nodeId.get(), ids, claims);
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
                    engine.protocol.filterBatch(conn, engine.nodeId.get(), ids, claims, reasons);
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
                        failOutcomes.put(fo.taskId(), fo);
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
                    engine.protocol.laterBatch(conn, engine.nodeId.get(), ids, claims, delayMicros);
                }

                BiPredicate<String, List<Long>> lose = engine.testLoseCommit.get();
                if (lose != null) {
                    List<Long> batchIds = new ArrayList<>(rows.size());
                    for (PostgresProtocol.ClaimedRow row : rows) {
                        batchIds.add(row.taskId());
                    }
                    if (lose.test(worker.topicRef.name(), batchIds)) {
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

        for (PushPath.PushOutcome pushed : committedPushes) {
            engine.pushes.announceCommitted(pushed);
        }

        if (!failed.isEmpty() || !later.isEmpty()) {
            engine.wakeHousekeeper();
        }
        if (prefetchLimit > 0) {
            return prefetched(prefetchHolder.get(), failOutcomes);
        }
        return CommitResult.committed(NextBatch.NONE, failOutcomes);
    }

    void emitOutcomes(
        List<PostgresProtocol.ClaimedRow> rows,
        Map<Long, Decision> decisions,
        Map<Long, TaskEvent.Run> runs,
        Map<Long, Duration> durations,
        Duration commitDuration,
        CommitResult result
    ) {
        if (runs.isEmpty()) {
            return;
        }
        if (result.rolledBack()) {
            emitLost(rows, decisions, runs, durations, commitDuration,
                new VardeException("Completion transaction rolled back"));
            return;
        }
        for (PostgresProtocol.ClaimedRow row : rows) {
            TaskEvent.Run run = runs.get(row.taskId());
            if (run == null) {
                continue;
            }
            Decision d = decisions.getOrDefault(row.taskId(), EngineSupport.MISSING_DECISION);
            Duration handler = durations.getOrDefault(row.taskId(), Duration.ZERO);
            PostgresProtocol.FailOutcome fo = result.failOutcomes().get(row.taskId());
            TaskEvent event = switch (d) {
                case Decision.Success _ -> new TaskEvent.Completed(run, handler, commitDuration);
                case Decision.Cancelled _ -> new TaskEvent.Cancelled(run, handler, commitDuration);
                case Decision.Filtered f -> new TaskEvent.Filtered(run, handler, commitDuration, f.reason());
                case Decision.Later l -> new TaskEvent.Later(run, handler, commitDuration, EngineSupport.clampDelay(l.delay()));
                case Decision.Retry r -> fo == null
                    ? lost(run, handler, commitDuration, d)
                    : fo.dead()
                        ? new TaskEvent.DeadLettered(run, handler, commitDuration, r.cause(), true)
                        : new TaskEvent.Retried(run, handler, commitDuration, r.cause(), r.counted(), fo.nextRun());
                case Decision.DeadLetter dl -> fo == null
                    ? lost(run, handler, commitDuration, d)
                    : new TaskEvent.DeadLettered(run, handler, commitDuration, dl.cause(), false);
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
        Map<Long, Decision> decisions,
        Map<Long, TaskEvent.Run> runs,
        Map<Long, Duration> durations,
        Duration commitDuration,
        Throwable cause
    ) {
        if (runs.isEmpty()) {
            return;
        }
        for (PostgresProtocol.ClaimedRow row : rows) {
            TaskEvent.Run run = runs.get(row.taskId());
            if (run != null) {
                engine.emit(new TaskEvent.LostClaim(run, durations.getOrDefault(row.taskId(), Duration.ZERO),
                    commitDuration, decisions.getOrDefault(row.taskId(), EngineSupport.MISSING_DECISION), cause));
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

    record FilteredItem(long taskId, int claimToken, String reason) {}

    /**
     * Result of one completion transaction: the prefetched next batch, whether the transaction was
     * rolled back (test crash simulation), and the per-task outcome of every failure it recorded
     * (a failed row missing from the map was fenced).
     */
    record CommitResult(NextBatch next, boolean rolledBack, Map<Long, PostgresProtocol.FailOutcome> failOutcomes) {
        static final CommitResult ROLLED_BACK = new CommitResult(NextBatch.NONE, true, Map.of());

        static CommitResult committed(NextBatch next, Map<Long, PostgresProtocol.FailOutcome> failOutcomes) {
            return new CommitResult(next, false, failOutcomes);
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
