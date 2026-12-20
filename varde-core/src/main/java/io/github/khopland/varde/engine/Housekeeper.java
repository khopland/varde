package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.extension.InternalTopic;

import org.jspecify.annotations.Nullable;

/** Heartbeat and self-fencing, orphan reconciliation, the event-driven housekeeper loop, and periodic maintenance (reindex, retention and pruning). */
final class Housekeeper {

    private final VardeEngine engine;

    Housekeeper(VardeEngine engine) {
        this.engine = engine;
    }

    // -----------------------------------------------------------------------
    // Heartbeat, local self-fencing & live-node orphan reconciliation (H1, H4, H8)
    // -----------------------------------------------------------------------
    void runHeartbeatTick() {
        engine.heartbeatLock.lock();
        try {
            runHeartbeatTickLocked();
        } finally {
            engine.heartbeatLock.unlock();
        }
    }

    void runHeartbeatTickLocked() {
        if (engine.closed.get() || engine.healthReporter.isFenced()) {
            return;
        }
        long id = engine.nodeId.get();
        if (id <= 0) {
            return;
        }
        long startNanos = System.nanoTime();
        try {
            // Single-statement tick in autoCommit: exactly 1 wire RTT per heartbeat
            PostgresProtocol.TickResult tick = engine.tx.inAutoCommitDirect(
                engine.heartbeatDataSource,
                conn -> engine.protocol.nodeTick(conn, id, engine.nodeLease)
            );
            Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            engine.safeObserve(() -> engine.observer.onHeartbeat(tick.alive(), elapsed));
            if (!tick.alive()) {
                engine.fenced.set(true);
                engine.lastHeartbeatOk.set(false);
                VardeEngine.log.error("Varde node {} lease expired or was stopped — node is now FENCED", id);
                engine.wakeAllTopics();
                return;
            }
            engine.lastHeartbeatOk.set(true);
            engine.lastHeartbeatAt.set(Instant.now());
            // M-9: Anchor watchdog to tick start (before DB tx_now()) so slow ticks cannot over-estimate lease
            engine.lastHeartbeatSuccessNanos.set(startNanos);

            for (Long cancelledId : tick.cancelRequestedIds()) {
                ActiveTaskHandle<?> handle = engine.activeTasks.get(cancelledId);
                if (handle != null) {
                    handle.markCancelRequested();
                }
            }

            // H1: Reconcile DB-active rows owned by this node against local activeTasks map.
            // Require absence across 2 consecutive ticks so we never race an in-flight claim().
            reconcileOrphans(id, tick.activeTaskIds(), tick.activeClaims());
        } catch (RuntimeException e) {
            engine.lastHeartbeatOk.set(false);
            engine.safeObserve(() -> engine.observer.onHeartbeat(false, Duration.ofNanos(System.nanoTime() - startNanos)));
            VardeEngine.log.warn("Varde heartbeat tick failed for node {}: {}", id, e.getMessage());
            // Re-evaluate local watchdog immediately on failure
            var _ = engine.healthReporter.isFenced();
        }
    }

    /** Interrupts the handlers of active tasks whose deadline has passed. */
    void sweepDeadlines() {
        try {
            for (ActiveTaskHandle<?> handle : engine.activeTasks.values()) {
                if (handle.batchDeadline.pass()) {
                    handle.interruptForDeadline();
                }
            }
        } catch (RuntimeException e) {
            // An exception would end the periodic sweep
            VardeEngine.log.warn("Deadline sweep failed: {}", e.getMessage());
        }
    }

    void reconcileOrphans(long myNodeId, long[] dbActiveIds, int[] dbActiveClaims) {
        if (dbActiveIds.length == 0) {
            engine.orphanCandidates.clear();
            return;
        }
        Set<Long> seenDb = ConcurrentHashMap.newKeySet(dbActiveIds.length);
        List<Long> toRequeueIds = null;
        List<Integer> toRequeueClaims = null;

        for (int i = 0; i < dbActiveIds.length; i++) {
            long taskId = dbActiveIds[i];
            int claims = dbActiveClaims[i];
            seenDb.add(taskId);
            if (engine.activeTasks.containsKey(taskId) || engine.claimedInFlight.contains(taskId)) {
                engine.orphanCandidates.remove(taskId);
                continue;
            }
            Integer prevClaims = engine.orphanCandidates.put(taskId, claims);
            if (prevClaims != null && prevClaims == claims) {
                if (toRequeueIds == null || toRequeueClaims == null) {
                    toRequeueIds = new ArrayList<>();
                    toRequeueClaims = new ArrayList<>();
                }
                toRequeueIds.add(taskId);
                toRequeueClaims.add(claims);
                engine.orphanCandidates.remove(taskId);
            }
        }
        for (Long key : new ArrayList<>(engine.orphanCandidates.keySet())) {
            if (!seenDb.contains(key)) {
                engine.orphanCandidates.remove(key);
            }
        }

        if (toRequeueIds != null && toRequeueClaims != null && !toRequeueIds.isEmpty()) {
            long[] ids = new long[toRequeueIds.size()];
            int[] cls = new int[toRequeueClaims.size()];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = toRequeueIds.get(i);
                cls[i] = toRequeueClaims.get(i);
            }
            try {
                PostgresProtocol.TopicEffect effect = engine.tx.inTransactionDirect(
                    engine.heartbeatDataSource, conn -> engine.protocol.requeueOrphansWithWoken(conn, myNodeId, ids, cls));
                if (effect.affected() > 0) {
                    VardeEngine.log.warn("Reconciled {} orphaned active task(s) on node {}", effect.affected(), myNodeId);
                    engine.wakeAllTopics();
                }
                if (!effect.topicIds().isEmpty()) {
                    engine.announceTopics(effect.topicIds());
                }
            } catch (RuntimeException e) {
                VardeEngine.log.debug("Failed to requeue orphaned tasks on node {}: {}", myNodeId, e.getMessage());
            }
        }
    }

    // -----------------------------------------------------------------------
    // Event-driven housekeeper (sleeps until next_wake_at)
    // -----------------------------------------------------------------------
    /**
     * When the sleeping loop will run its next pass, on the database clock and on this JVM's monotonic clock;
     * null while a pass is running or has failed.
     */
    private record PlannedWake(Instant serverTime, long nanoTime) {}

    private volatile @Nullable PlannedWake plannedWake;
    private volatile @Nullable Instant lastAutoReviveAt;
    private volatile @Nullable Instant lastBatchSweepAt;
    private volatile long lastDedupPruneNanos = System.nanoTime();

    /**
     * When the earliest of some newly scheduled tasks is due: at a point in database time, a delay after a
     * {@link System#nanoTime()} reading, or both when the tasks mix the two. Kept apart so that neither is
     * ever converted through a wall clock that may disagree with the database's.
     */
    record NextDue(@Nullable Instant runAt, @Nullable Long nanoTime) {

        static NextDue at(Instant runAt) {
            return new NextDue(runAt, null);
        }

        static NextDue after(long delayMicros) {
            return new NextDue(null, System.nanoTime() + TimeUnit.MICROSECONDS.toNanos(delayMicros));
        }

        static @Nullable NextDue earliest(@Nullable NextDue a, @Nullable NextDue b) {
            if (a == null || b == null) {
                return a != null ? a : b;
            }
            Instant runAt = a.runAt;
            if (runAt == null || (b.runAt != null && b.runAt.isBefore(runAt))) {
                runAt = b.runAt;
            }
            Long nanoTime = a.nanoTime;
            if (nanoTime == null || (b.nanoTime != null && b.nanoTime - nanoTime < 0)) {
                nanoTime = b.nanoTime;
            }
            return new NextDue(runAt, nanoTime);
        }
    }

    /** True when the loop already plans a pass no later than {@code due}, so waking it would find nothing to do. */
    boolean isCoveredByPlan(NextDue due) {
        PlannedWake plan = plannedWake;
        if (plan == null) {
            return false;
        }
        Instant runAt = due.runAt();
        Long nanoTime = due.nanoTime();
        return (runAt == null || !runAt.isBefore(plan.serverTime()))
            && (nanoTime == null || nanoTime - plan.nanoTime() >= 0);
    }

    /**
     * A little extra sleep, different on every node, so nodes waiting for the same due time do not all run
     * the same pass at once. At most 5% and 100 ms when something may be due; up to 3 s on the idle poll.
     */
    static long jitterMillis(long sleepMs) {
        long bound = sleepMs >= 30_000L ? 3_000L : Math.min(100L, sleepMs / 20);
        return ThreadLocalRandom.current().nextLong(bound + 1);
    }

    void housekeepLoop() {
        while (!engine.draining.get() && !engine.closed.get() && !engine.healthReporter.isFenced()) {
            // Until this pass has planned the next one, every wake-up counts: the pass may not see what caused it.
            plannedWake = null;
            // Read the wake epoch BEFORE housekeeping so a delayed push or retry racing with this pass is not missed.
            long seen = engine.housekeepEpoch.get();
            long sleepMs = 30_000L;
            try {
                PostgresProtocol.HousekeepResult res;
                engine.housekeepExecLock.lock();
                try {
                    // Each housekeeping statement is atomic on its own (phase 2 is fenced), so no COMMIT RTT
                    res = engine.tx.inAutoCommit(
                        engine.dataSource,
                        conn -> engine.protocol.promoteAndExpire(conn, 500)
                    );
                    if (res.promoted() > 0 || res.expiredTtl() > 0 || res.requeued() > 0) {
                        engine.safeObserve(() -> engine.observer.onHousekeep(res.promoted(), res.expiredTtl(), res.requeued()));
                    }
                    // Promoted or requeued tasks may belong to topics processed on other nodes
                    engine.announceTopics(res.topicIds());
                    if (res.promoted() < 500 && res.expiredTtl() < 500 && res.reclaimed() < 500) {
                        maybeAutoRevive(res.serverNow());
                        maybeSweepBatches(res.serverNow());
                        maybePruneDedupWindows();
                    }
                } finally {
                    engine.housekeepExecLock.unlock();
                }
                if (res.promoted() >= 500 || res.expiredTtl() >= 500 || res.reclaimed() >= 500) {
                    continue;
                }
                if (res.nextWakeAt() != null) {
                    long delta = Duration.between(res.serverNow(), res.nextWakeAt()).toMillis();
                    sleepMs = Math.clamp(delta, 50L, 30_000L);
                }
                Long localAutoReviveCap = localAutoReviveSleepCapMs();
                if (localAutoReviveCap != null && localAutoReviveCap < sleepMs) {
                    sleepMs = localAutoReviveCap;
                }
                sleepMs += jitterMillis(sleepMs);
                plannedWake = new PlannedWake(
                    res.serverNow().plusMillis(sleepMs), System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(sleepMs));
            } catch (RuntimeException e) {
                if (!engine.draining.get() && !engine.closed.get()) {
                    VardeEngine.log.warn("Housekeeper cycle failed: {}", e.getMessage());
                    sleepMs = 1_000L;
                }
            }

            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(sleepMs);
            engine.housekeepLock.lock();
            try {
                while (remainingNanos > 0 && engine.housekeepEpoch.get() == seen && !engine.draining.get() && !engine.closed.get() && !engine.healthReporter.isFenced()) {
                    remainingNanos = engine.housekeepWake.awaitNanos(remainingNanos);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                engine.housekeepLock.unlock();
            }
        }
    }

    /**
     * Rebuilds bloated or invalid {@code run_queue} indexes now, ignoring {@code reindexInterval} (but not
     * another node's run in progress). Returns the names of the rebuilt indexes.
     */
    public List<String> reindexOnce() {
        return reindex(Duration.ZERO, Integer.MAX_VALUE).rebuilt();
    }

    /** Current size, estimated bloat and validity of every {@code run_queue} index. */
    public List<IndexMaintenance.IndexStat> indexStats() {
        return engine.tx.inAutoCommit(engine.dataSource, IndexMaintenance::indexStats);
    }

    IndexMaintenance.Report reindex(Duration minInterval) {
        return reindex(minInterval, 1);
    }

    IndexMaintenance.Report reindex(Duration minInterval, int maxBloatedRebuilds) {
        long me = engine.nodeId.get();
        boolean leased = engine.tx.inAutoCommit(engine.dataSource, conn -> IndexMaintenance.tryAcquire(
            conn, IndexMaintenance.REINDEX_LEASE, me, minInterval, EngineSupport.MAINTENANCE_LEASE_STALE_AFTER));
        if (!leased) {
            return IndexMaintenance.Report.SKIPPED;
        }
        try {
            return engine.tx.inAutoCommitDirect(engine.maintenanceDataSource,
                conn -> IndexMaintenance.run(conn, engine.reindexBloatThreshold, EngineSupport.REINDEX_MIN_BYTES, maxBloatedRebuilds));
        } finally {
            releaseLease(IndexMaintenance.REINDEX_LEASE, me);
        }
    }

    void releaseLease(String lease, long me) {
        try {
            engine.tx.inAutoCommit(engine.dataSource, conn -> {
                IndexMaintenance.release(conn, lease, me);
                return Boolean.TRUE;
            });
        } catch (RuntimeException e) {
            // The lease goes stale after MAINTENANCE_LEASE_STALE_AFTER and is taken over then
            VardeEngine.log.warn("Failed to release maintenance lease {}: {}", lease, e.getMessage());
        }
    }

    /**
     * Deletes outcomes older than their topic and outcome retention. Returns the number of outcomes deleted.
     */
    public int purgeExpiredOutcomesOnce() {
        return inBatches(conn -> engine.protocol.purgeExpiredOutcomes(conn, VardeEngine.PURGE_BATCH, engine::purgeCallbacksFor));
    }

    /**
     * Deletes dead letters older than their topic's dead-letter retention (topics without one keep theirs).
     * Returns the number of dead letters deleted.
     */
    public int purgeExpiredDeadLettersOnce() {
        return inBatches(conn -> engine.protocol.purgeExpiredDeadLetters(conn, VardeEngine.PURGE_BATCH, engine::purgeCallbacksFor));
    }

    /**
     * Deletes {@code varde.node} rows that stopped (or whose lease expired) longer than the configured node
     * retention ago and that no claimed task references. Returns the number of node rows deleted.
     */
    public int pruneStoppedNodesOnce() {
        return inBatches(conn -> engine.protocol.pruneStoppedNodes(conn, engine.nodeRetention, VardeEngine.PURGE_BATCH));
    }

    /** Deletes attempt-error rows of finished tasks older than their topic's retention. Returns the rows deleted. */
    public int pruneAttemptErrorsOnce() {
        return inBatches(conn -> engine.protocol.pruneAttemptErrors(conn, VardeEngine.PURGE_BATCH));
    }

    /** Deletes ended {@code dedupKey(key, window)} windows. Returns the rows deleted. */
    public int pruneDedupWindowsOnce() {
        return inBatches(conn -> engine.protocol.pruneDedupWindows(conn, VardeEngine.PURGE_BATCH));
    }

    /**
     * Runs {@code batch} in its own transaction until it deletes fewer than {@link VardeEngine#PURGE_BATCH} rows or
     * the engine stops. Returns the rows deleted.
     */
    private int inBatches(EngineTx.SqlWork<Integer> batch) {
        int total = 0;
        int deleted;
        do {
            deleted = engine.tx.inTransaction(engine.dataSource, batch);
            total += deleted;
        } while (deleted >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }

    /**
     * Automatically revives due dead letters across unpaused topics that have a
     * {@link DeadLetterAutoRevive} policy configured. Returns the number of dead letters revived.
     */
    public int autoReviveDeadLettersOnce() {
        engine.housekeepExecLock.lock();
        try {
            int total = 0;
            PostgresProtocol.TopicEffect effect;
            do {
                effect = engine.tx.inTransaction(engine.dataSource,
                    conn -> engine.protocol.autoReviveDeadLetters(conn, VardeEngine.PURGE_BATCH));
                total += effect.affected();
                engine.announceTopics(effect.topicIds());
            } while (effect.affected() >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
            return total;
        } finally {
            engine.housekeepExecLock.unlock();
        }
    }

    /** Runs {@link #completeReadyBatchesOnce()} at most once a minute. */
    private void maybeSweepBatches(Instant serverNow) {
        Instant last = lastBatchSweepAt;
        if (last != null && !serverNow.isBefore(last) && Duration.between(last, serverNow).toSeconds() < 60) {
            return;
        }
        lastBatchSweepAt = serverNow;
        try {
            completeReadyBatchesOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Batch completion sweep failed: {}", e.getMessage());
        }
    }

    /**
     * Completes sealed batches with nothing pending that were left uncompleted (a node stopped between finishing a
     * batch's last member in an auto-committed statement and completing the batch). Returns the batches completed.
     */
    public int completeReadyBatchesOnce() {
        int total = 0;
        List<Long> ready;
        do {
            ready = engine.tx.inAutoCommit(engine.dataSource,
                conn -> engine.protocol.batchStore().findReady(conn, VardeEngine.PURGE_BATCH));
            if (ready.isEmpty()) {
                break;
            }
            List<Long> ids = ready;
            BatchStore.Completed completed = engine.tx.inAutoCommit(engine.dataSource,
                conn -> engine.protocol.batchStore().completeReadyCounted(conn, ids));
            engine.announceTopics(completed.wokenTopics());
            total += completed.count();
        } while (ready.size() >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }

    /** Deletes batches that completed or were cancelled longer than the batch retention ago. Returns the rows deleted. */
    public int pruneFinishedBatchesOnce() {
        return inBatches(conn -> engine.protocol.batchStore().pruneFinished(conn, engine.batchRetention, VardeEngine.PURGE_BATCH));
    }

    private static final long DEDUP_PRUNE_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(2);

    private void maybePruneDedupWindows() {
        long now = System.nanoTime();
        if (now - lastDedupPruneNanos < DEDUP_PRUNE_INTERVAL_NANOS) {
            return;
        }
        lastDedupPruneNanos = now;
        try {
            pruneDedupWindowsOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Dedup window prune failed: {}", e.getMessage());
        }
    }

    private void maybeAutoRevive(Instant serverNow) {
        Long cap = localAutoReviveSleepCapMs();
        long intervalMs = cap != null ? cap : 30_000L;
        Instant last = lastAutoReviveAt;
        if (last != null && !serverNow.isBefore(last)
                && Duration.between(last, serverNow).toMillis() < intervalMs) {
            return;
        }
        lastAutoReviveAt = serverNow;
        try {
            autoReviveDeadLettersOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Dead-letter auto-revive failed: {}", e.getMessage());
        }
    }

    private @Nullable Long localAutoReviveSleepCapMs() {
        long minMs = Long.MAX_VALUE;
        for (InternalTopic<?> reg : engine.registrations.values()) {
            TopicOptions opts = reg.options();
            if (opts != null && opts.deadLetterAutoRevive() != null) {
                long afterMs = opts.deadLetterAutoRevive().after().toMillis();
                if (afterMs < minMs) {
                    minMs = afterMs;
                }
            }
        }
        if (minMs == Long.MAX_VALUE) {
            return null;
        }
        return Math.clamp(minMs, 1_000L, 30_000L);
    }

    void runMaintenance() {
        if (engine.draining.get() || engine.closed.get() || engine.healthReporter.isFenced()) {
            return;
        }
        if (!engine.reindexInterval.isZero()) {
            try {
                reindex(engine.reindexInterval);
            } catch (RuntimeException e) {
                VardeEngine.log.warn("Index maintenance failed: {}", e.getMessage());
            }
        }
        try {
            autoReviveDeadLettersOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Dead-letter auto-revive failed: {}", e.getMessage());
        }
        try {
            purgeExpiredOutcomesOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Outcome retention purge failed: {}", e.getMessage());
        }
        try {
            purgeExpiredDeadLettersOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Dead-letter retention purge failed: {}", e.getMessage());
        }
        try {
            pruneStoppedNodesOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Stopped-node prune failed: {}", e.getMessage());
        }
        try {
            pruneAttemptErrorsOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Attempt-error prune failed: {}", e.getMessage());
        }
        try {
            pruneDedupWindowsOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Dedup window prune failed: {}", e.getMessage());
        }
        try {
            completeReadyBatchesOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Batch completion sweep failed: {}", e.getMessage());
        }
        try {
            pruneFinishedBatchesOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Finished batch prune failed: {}", e.getMessage());
        }
    }
}
