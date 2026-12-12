package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** Heartbeat and self-fencing, orphan reconciliation, the event-driven housekeeper loop, and periodic maintenance (partitions, reindex, retention and pruning). */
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
        List<PostgresProtocol.ProgressUpdate> batch = drainProgressUpdates();
        long startNanos = System.nanoTime();
        try {
            // Single-statement tick in autoCommit: exactly 1 wire RTT per heartbeat
            PostgresProtocol.TickResult tick = engine.tx.inAutoCommitDirect(
                engine.heartbeatDataSource,
                conn -> engine.protocol.nodeTick(conn, id, engine.nodeLease, batch)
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
            Integer prevClaims = engine.orphanCandidates.putIfAbsent(taskId, claims);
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
                int requeued = engine.tx.inTransactionDirect(engine.heartbeatDataSource, conn -> engine.protocol.requeueOrphans(conn, myNodeId, ids, cls));
                if (requeued > 0) {
                    VardeEngine.log.warn("Reconciled {} orphaned active task(s) on node {}", requeued, myNodeId);
                    engine.wakeAllTopics();
                }
            } catch (RuntimeException e) {
                VardeEngine.log.debug("Failed to requeue orphaned tasks on node {}: {}", myNodeId, e.getMessage());
            }
        }
    }

    List<PostgresProtocol.ProgressUpdate> drainProgressUpdates() {
        if (engine.pendingProgress.isEmpty()) {
            return List.of();
        }
        List<PostgresProtocol.ProgressUpdate> updates = new ArrayList<>();
        for (Long key : new ArrayList<>(engine.pendingProgress.keySet())) {
            PostgresProtocol.ProgressUpdate u = engine.pendingProgress.remove(key);
            if (u != null) {
                updates.add(u);
            }
        }
        return updates;
    }

    // -----------------------------------------------------------------------
    // Event-driven housekeeper (sleeps until next_wake_at)
    // -----------------------------------------------------------------------
    void housekeepLoop() {
        while (!engine.draining.get() && !engine.closed.get() && !engine.healthReporter.isFenced()) {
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
                } finally {
                    engine.housekeepExecLock.unlock();
                }
                if (res.promoted() >= 500 || res.expiredTtl() >= 500 || res.requeued() >= 500) {
                    continue;
                }
                if (res.nextWakeAt() != null) {
                    long delta = Duration.between(res.serverNow(), res.nextWakeAt()).toMillis();
                    sleepMs = Math.clamp(delta, 50L, 30_000L);
                }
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

    /** Runs one partition maintenance pass (ensure upcoming + DETACH PARTITION CONCURRENTLY on expired). */
    public int maintainPartitionsOnce() {
        engine.tx.inTransactionVoid(engine.dataSource, engine.protocol::ensurePartitions);
        // Horizon = the longest retention any topic asks for (shorter topics are purged row by row)
        List<PostgresProtocol.ExpiredPartition> expired = engine.tx.inTransaction(
            engine.dataSource,
            conn -> engine.protocol.findExpiredPartitions(conn, 1)
        );
        if (expired.isEmpty()) {
            return 0;
        }
        long me = engine.nodeId.get();
        boolean leased = engine.tx.inAutoCommit(engine.dataSource, conn -> IndexMaintenance.tryAcquire(
            conn, IndexMaintenance.PARTITION_DETACH_LEASE, me, Duration.ZERO, EngineSupport.MAINTENANCE_LEASE_STALE_AFTER));
        if (!leased) {
            return 0; // another node is detaching right now
        }
        try {
            return engine.tx.inAutoCommitDirect(engine.maintenanceDataSource, conn -> {
                int dropped = 0;
                for (PostgresProtocol.ExpiredPartition part : expired) {
                    if (engine.protocol.detachAndDropPartitionConcurrently(conn, part)) {
                        dropped++;
                    }
                }
                return dropped;
            });
        } finally {
            releaseLease(IndexMaintenance.PARTITION_DETACH_LEASE, me);
        }
    }

    /**
     * Rebuilds bloated or invalid {@code run_queue} indexes now, ignoring {@code reindexInterval} (but not
     * another node's run in progress). Returns the names of the rebuilt indexes.
     */
    public List<String> reindexOnce() {
        return reindex(Duration.ZERO).rebuilt();
    }

    /** Current size, estimated bloat and validity of every {@code run_queue} index. */
    public List<IndexMaintenance.IndexStat> indexStats() {
        return engine.tx.inAutoCommit(engine.dataSource, IndexMaintenance::indexStats);
    }

    IndexMaintenance.Report reindex(Duration minInterval) {
        long me = engine.nodeId.get();
        boolean leased = engine.tx.inAutoCommit(engine.dataSource, conn -> IndexMaintenance.tryAcquire(
            conn, IndexMaintenance.REINDEX_LEASE, me, minInterval, EngineSupport.MAINTENANCE_LEASE_STALE_AFTER));
        if (!leased) {
            return IndexMaintenance.Report.SKIPPED;
        }
        try {
            return engine.tx.inAutoCommitDirect(engine.maintenanceDataSource,
                conn -> IndexMaintenance.run(conn, engine.reindexBloatThreshold, EngineSupport.REINDEX_MIN_BYTES));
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
     * Deletes outcomes (and their payload bodies) of topics whose retention is shorter than the longest
     * retention of any topic, which is what whole-partition drops honour. Returns the number of outcomes deleted.
     */
    public int purgeShortRetentionOnce() {
        int total = 0;
        int batch;
        do {
            batch = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.purgeShortRetention(conn, VardeEngine.PURGE_BATCH));
            total += batch;
        } while (batch >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }

    /**
     * Deletes dead letters older than their topic's dead-letter retention (topics without one keep theirs).
     * Returns the number of dead letters deleted.
     */
    public int purgeExpiredDeadLettersOnce() {
        int total = 0;
        int batch;
        do {
            batch = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.purgeExpiredDeadLetters(conn, VardeEngine.PURGE_BATCH));
            total += batch;
        } while (batch >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }

    /**
     * Deletes {@code varde.node} rows that stopped (or whose lease expired) longer than the configured node
     * retention ago and that no claimed task references. Returns the number of node rows deleted.
     */
    public int pruneStoppedNodesOnce() {
        int total = 0;
        int batch;
        do {
            batch = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.pruneStoppedNodes(conn, engine.nodeRetention, VardeEngine.PURGE_BATCH));
            total += batch;
        } while (batch >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }

    /** Deletes attempt-error rows of finished tasks older than their topic's retention. Returns the rows deleted. */
    public int pruneAttemptErrorsOnce() {
        int total = 0;
        int batch;
        do {
            batch = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.pruneAttemptErrors(conn, VardeEngine.PURGE_BATCH));
            total += batch;
        } while (batch >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }

    void runMaintenance() {
        if (engine.draining.get() || engine.closed.get() || engine.healthReporter.isFenced()) {
            return;
        }
        if (engine.managePartitions) {
            try {
                maintainPartitionsOnce();
            } catch (RuntimeException e) {
                VardeEngine.log.warn("Partition maintenance failed: {}", e.getMessage());
            }
            if (!engine.reindexInterval.isZero()) {
                try {
                    reindex(engine.reindexInterval);
                } catch (RuntimeException e) {
                    VardeEngine.log.warn("Index maintenance failed: {}", e.getMessage());
                }
            }
        }
        try {
            purgeShortRetentionOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Short-retention purge failed: {}", e.getMessage());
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
            pruneFinishedBatchesOnce();
        } catch (RuntimeException e) {
            VardeEngine.log.warn("Finished-batch prune failed: {}", e.getMessage());
        }
    }

    /** Deletes finished batches past the longest succeeded retention of any topic; returns the count. */
    public int pruneFinishedBatchesOnce() {
        int total = 0;
        int batch;
        do {
            batch = engine.tx.inTransaction(engine.dataSource, conn -> engine.batchStore.prune(conn, VardeEngine.PURGE_BATCH));
            total += batch;
        } while (batch >= VardeEngine.PURGE_BATCH && !engine.draining.get() && !engine.closed.get());
        return total;
    }
}
