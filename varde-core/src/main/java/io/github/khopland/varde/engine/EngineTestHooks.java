package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.ClaimGate;

import org.jspecify.annotations.Nullable;

/** Hooks for VardeTester and the engine's own tests: simulated clock, quiescence, holds and in-flight probes. Not part of the stable API. */
public final class EngineTestHooks {

    private final VardeEngine engine;

    EngineTestHooks(VardeEngine engine) {
        this.engine = engine;
    }

    /**
     * Test hook: advances (or, with a negative {@code delta}, rewinds) a simulated DB clock offset and
     * shifts this node's lease by the same amount while holding the heartbeat lock, so concurrent
     * heartbeat ticks cannot overwrite {@code expires_at} with the old clock and fence the node.
     */
    public void advanceSimulatedClock(Duration delta, Runnable advanceClockOffset) {
        Objects.requireNonNull(delta, "delta");
        Objects.requireNonNull(advanceClockOffset, "advanceClockOffset");
        // The heartbeat lock keeps heartbeat ticks out, but housekeeping on other threads judges this
        // node's lease against the clock it read when its pass began, and marks the node stopped if the
        // lease looks expired. Moving forward is safe when the lease is extended before the clock moves:
        // a stale (earlier) clock only makes the lease look longer. Moving back is not: a pass that read
        // the old, later clock and then sees the shrunken lease would stop the node. So a rewind also
        // excludes housekeeping passes, and moves the clock before shrinking the lease.
        boolean backwards = delta.isNegative();
        if (backwards) {
            engine.housekeepExecLock.lock();
        }
        engine.heartbeatLock.lock();
        try {
            if (backwards) {
                advanceClockOffset.run();
            }
            long id = engine.nodeId.get();
            if (id > 0 && !engine.closed.get() && !engine.healthReporter.isFenced()) {
                engine.tx.inTransactionDirect(engine.heartbeatDataSource, conn -> {
                    try (var ps = conn.prepareStatement(
                        "UPDATE varde.node SET expires_at = expires_at + (? * interval '1 millisecond') "
                            + "WHERE id = ? AND stopped_at IS NULL")) {
                        ps.setLong(1, delta.toMillis());
                        ps.setLong(2, id);
                        return ps.executeUpdate();
                    }
                });
                engine.lastHeartbeatSuccessNanos.set(System.nanoTime());
            }
            if (!backwards) {
                advanceClockOffset.run();
            }
        } finally {
            engine.heartbeatLock.unlock();
            if (backwards) {
                engine.housekeepExecLock.unlock();
            }
        }
        engine.runHousekeepingOnce();
        engine.wakeHousekeeper();
    }

    /**
     * Test hook: true when no worker on this node is executing, committing, or inside its claim
     * window, and no claimed or prefetched task is awaiting its completion commit.
     */
    public boolean isQuiescent() {
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            if (worker.busyCount() > 0) {
                return false;
            }
        }
        return engine.claimedInFlight.isEmpty();
    }

    /**
     * Test hook: deletes every task in {@code run_queue}, {@code dead_letter}, and {@code task_outcome}, every batch
     * and dedup window, and resumes paused topics. Topics and nodes are kept. Callers must hold
     * every topic and wait for {@link #isQuiescent()} first so no worker is mid-claim or mid-commit.
     */
    public void purgeTaskStateForTests() {
        engine.tx.inTransaction(engine.dataSource, conn -> {
            try (var st = conn.createStatement()) {
                st.execute("DELETE FROM varde.run_queue");
                st.execute("DELETE FROM varde.dead_letter");
                st.execute("DELETE FROM varde.task_outcome");
                st.execute("DELETE FROM varde.task_attempt_error");
                try (var rs = st.executeQuery("SELECT to_regclass('varde.rate_limit_bucket') IS NOT NULL")) {
                    if (rs.next() && rs.getBoolean(1)) {
                        st.execute("DELETE FROM varde.rate_limit_bucket");
                    }
                }
                st.execute("DELETE FROM varde.dedup_window");
                st.execute("DELETE FROM varde.task_batch");
                return st.executeUpdate("UPDATE varde.topic SET paused_at = NULL WHERE paused_at IS NOT NULL");
            }
        });
        engine.orphanCandidates.clear();
    }

    /**
     * Test hook: deletes every row of {@code tables}, plain table names in the engine's schema such as a companion
     * module's {@code flow_run}, in one transaction and in the given order.
     */
    public void deleteAllRowsForTests(List<String> tables) {
        for (String table : tables) {
            if (!table.matches("[a-z_][a-z0-9_]*")) {
                throw new IllegalArgumentException("Not a plain table name: " + table);
            }
        }
        if (tables.isEmpty()) {
            return;
        }
        engine.tx.inTransaction(engine.dataSource, conn -> {
            try (var st = conn.createStatement()) {
                for (String table : tables) {
                    st.execute("DELETE FROM varde." + table);
                }
            }
            return tables.size();
        });
    }

    /** Test hook: installs an in-memory claim hold predicate (true = hold topic) and returns the previous one. */
    public @Nullable Predicate<String> setTopicHold(@Nullable Predicate<String> holdPredicate) {
        Predicate<String> previous = engine.testHoldTopic.getAndSet(holdPredicate);
        engine.wakeAllTopicsForGate();
        return previous;
    }

    /** Test hook: installs a predicate that rolls back and requeues a batch's completion to simulate a pre-commit crash. */
    public void setLoseCommitPredicate(@Nullable BiPredicate<String, List<Long>> predicate) {
        engine.testLoseCommit.set(predicate);
    }

    /** Test hook: observes every committed push (both direct pushes and staged handler pushes). */
    public void addPushCaptureListener(VardeEngine.PushCaptureListener listener) {
        engine.pushCaptureListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Test hook: stops {@code listener}, added by {@link #addPushCaptureListener}, observing pushes. */
    public void removePushCaptureListener(VardeEngine.PushCaptureListener listener) {
        engine.pushCaptureListeners.remove(Objects.requireNonNull(listener, "listener"));
    }

    /** Test hook: true while any topic worker on this node is executing or committing a batch. */
    public boolean hasInFlightWorkers() {
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            if (worker.inFlightCount() > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Test hook: true while any slot of {@code topicName}'s workers is claiming (past its hold check) or executing.
     * Once this is false after a hold was installed, no slot can claim that topic until the hold lifts.
     */
    public boolean hasBusyWorkers(String topicName) {
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            if (worker.topicName().equals(topicName) && worker.busyCount() > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Test hook: true while any topic worker other than {@code allowedTopic} is executing or committing a batch,
     * or is between its topic-hold check and starting a batch (so it may still claim despite a newly set hold).
     */
    public boolean hasInFlightWorkersOtherThan(String allowedTopic) {
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            if (!worker.topicName().equals(allowedTopic) && worker.busyCount() > 0) {
                return true;
            }
        }
        return false;
    }

    /** Test hook: cumulative number of claimed tasks across all workers on this node. */
    public long totalClaimsCount() {
        long sum = 0;
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            sum += worker.totalClaimsCount();
        }
        return sum;
    }

    /** Test hook: wakes all topic workers immediately (including workers deferred by a ClaimGate). */
    public void wakeAllWorkers() {
        engine.wakeAllTopicsForGate();
    }

    /**
     * Test hook: returns how long all worker slots for {@code topicName} are currently deferred
     * by a {@link ClaimGate} relative to this engine's clock, or empty if not deferred.
     */
    public Optional<Duration> claimGateDeferDelay(String topicName) {
        Integer tid = engine.topicIds.get(topicName);
        if (tid == null) {
            return Optional.empty();
        }
        TopicWorker<?> worker = engine.workersByTopicId.get(tid);
        if (worker == null) {
            return Optional.empty();
        }
        Instant now = engine.engineNow();
        return worker.claimGateDeferredUntil()
            .map(until -> Duration.between(now, until))
            .filter(d -> !d.isNegative() && !d.isZero());
    }

    /** Test hook: returns the earliest scheduled run_at and DB clock for a topic, if any scheduled task exists. */
    public Optional<VardeEngine.NextScheduledRun> nextScheduledRun(String topicName) {
        return engine.tx.inTransaction(engine.dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topicName);
            if (tid == null) {
                return Optional.empty();
            }
            return engine.protocol.adminQueries().nextScheduledRun(conn, tid)
                .map(n -> new VardeEngine.NextScheduledRun(n.nextRunAt(), n.dbNow()));
        });
    }

    /**
     * Test hook: true when {@code topicName} has at least one {@code READY} task that is currently claimable
     * (not blocked by an active/retrying task, dead letter, or suspended task in the same {@code SINGULAR} lane).
     */
    public boolean hasClaimableReadyWork(String topicName) {
        return engine.tx.inTransaction(engine.dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topicName);
            if (tid == null) {
                return false;
            }
            try (var ps = conn.prepareStatement("""
                SELECT 1
                FROM varde.run_queue q
                JOIN varde.topic t ON t.id = q.topic_id
                WHERE q.topic_id = ?
                  AND q.state = 0
                  AND (t.ordering <> 1 OR (
                      NOT EXISTS (
                          SELECT 1 FROM varde.run_queue a
                          WHERE a.topic_id = q.topic_id AND a.identifier = q.identifier AND a.state = 1
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM varde.run_queue w
                          WHERE w.topic_id = q.topic_id AND w.identifier = q.identifier
                            AND w.state = 2 AND w.claims > 0
                            AND (w.priority > q.priority OR (w.priority = q.priority AND w.task_id < q.task_id))
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM varde.dead_letter d
                          WHERE t.lane_blocking >= 1
                            AND d.topic_id = q.topic_id AND d.identifier = q.identifier
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM varde.run_queue s
                          WHERE t.lane_blocking >= 2
                            AND s.topic_id = q.topic_id AND s.identifier = q.identifier AND s.state = 3
                      )
                  ))
                LIMIT 1
                """)) {
                ps.setInt(1, tid);
                try (var rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        });
    }

    /** Test hook: true while a topic worker for {@code topicName} on this node is executing or committing a batch. */
    public boolean hasInFlightWorkers(String topicName) {
        Integer tid = engine.topicIds.get(topicName);
        if (tid == null) {
            return false;
        }
        TopicWorker<?> worker = engine.workersByTopicId.get(tid);
        return worker != null && worker.inFlightCount() > 0;
    }

    /**
     * Test hook: lets one claim on {@code topicName} pass its hold. The worker that takes the permit
     * claims and runs one batch; completion does not prefetch the next batch because the topic stays held.
     */
    public void grantStepPermit(String topicName) {
        engine.testStepPermits.computeIfAbsent(topicName, _ -> new AtomicInteger()).incrementAndGet();
        engine.wakeAllTopicsForGate();
    }

    /** Test hook: step permits granted for {@code topicName} that no worker has taken yet. */
    public int stepPermitsLeft(String topicName) {
        AtomicInteger permits = engine.testStepPermits.get(topicName);
        return permits == null ? 0 : Math.max(0, permits.get());
    }

    /** Test hook: drops untaken step permits for {@code topicName}; returns how many were dropped. */
    public int revokeStepPermits(String topicName) {
        AtomicInteger permits = engine.testStepPermits.get(topicName);
        return permits == null ? 0 : Math.max(0, permits.getAndSet(0));
    }

    /** Test hook: tasks claimed on {@code topicName} by this node since it started. */
    public long claimedCount(String topicName) {
        long sum = 0;
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            if (worker.topicName().equals(topicName)) {
                sum += worker.totalClaimsCount();
            }
        }
        return sum;
    }

    /**
     * Test hook: installs a function that, for a claimed task of the given topic, returns a failure to
     * record instead of running the handler (null runs the handler). It is consulted once per claimed task.
     */
    public void setFailureInjector(@Nullable Function<String, @Nullable Throwable> injector) {
        engine.testFailureInjector.set(injector);
    }

    /** Test hook: removes {@code injector} if it is still the one {@link #setFailureInjector} installed. */
    public void clearFailureInjector(Function<String, @Nullable Throwable> injector) {
        engine.testFailureInjector.compareAndSet(Objects.requireNonNull(injector, "injector"), null);
    }

    /** The configured node lease. */
    public Duration nodeLease() {
        return engine.nodeLease;
    }

    /**
     * Test hook: the task {@code rootTaskId} and every task whose root it is (children, grandchildren,
     * ...), in id order, wherever they are now (queued, active, dead-lettered or finished). Tasks whose
     * body was dropped by retention are missing.
     */
    public List<VardeAdmin.TaskSummary> lineage(long rootTaskId) {
        return engine.tx.inTransaction(engine.dataSource, conn -> {
            try (var ps = conn.prepareStatement("""
                SELECT id, topic, identifier, state, claims, failures, parent_id, root_id,
                       created_at, completed_at, last_error, headers,
                       discard_reason, discarded_by
                FROM varde.task_view
                WHERE id = ? OR root_id = ?
                ORDER BY id
                """)) {
                ps.setLong(1, rootTaskId);
                ps.setLong(2, rootTaskId);
                List<VardeAdmin.TaskSummary> out = new ArrayList<>();
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(AdminQueries.readTaskSummary(rs));
                    }
                }
                return out;
            }
        });
    }

    /** Test hook: tasks claimed on {@code topicName} together with a completion (complete-and-claim). */
    public long prefetchedCount(String topicName) {
        long sum = 0;
        for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
            if (worker.topicName().equals(topicName)) {
                sum += worker.prefetchedClaims.get();
            }
        }
        return sum;
    }
}
