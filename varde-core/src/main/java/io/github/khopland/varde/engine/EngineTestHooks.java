package io.github.khopland.varde.engine;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeAdmin;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/** What the test kit can see and steer in a node. Not for applications. */
public final class EngineTestHooks {

    private static final Sql SHIFT_LEASE = Sql.load("test/shift_lease");
    private static final Sql NEXT_RUN = Sql.load("test/next_run");
    private static final Sql CLAIMABLE = Sql.load("test/claimable");

    private final VardeEngine engine;
    private final AtomicReference<@Nullable Predicate<String>> hold = new AtomicReference<>();
    private final Map<String, AtomicInteger> stepPermits = new ConcurrentHashMap<>();
    private final AtomicReference<@Nullable Function<String, @Nullable Throwable>> failures = new AtomicReference<>();
    private final AtomicReference<@Nullable BiPredicate<String, List<Long>>> loseCommit = new AtomicReference<>();
    private final List<VardeEngine.PushCaptureListener> pushListeners = new CopyOnWriteArrayList<>();

    EngineTestHooks(VardeEngine engine) {
        this.engine = engine;
    }

    /** Current simulated database time on this node. */
    public Instant now() {
        return engine.now();
    }

    // ---- what the engine asks ----

    void pushed(String topic, List<? extends TaskDraft<?>> drafts, List<PushResult> results) {
        pushListeners.forEach(listener -> listener.onCommittedPush(topic, drafts, results));
    }

    /** Whether the topic may not claim now. Uses up a step permit if that is what lets it. */
    boolean holdsClaim(String topic) {
        if (!engine.isTopicHeld(topic)) {
            return false;
        }
        AtomicInteger permits = stepPermits.get(topic);
        return permits == null || permits.getAndUpdate(left -> Math.max(0, left - 1)) <= 0;
    }

    boolean isHeld(String topic) {
        Predicate<String> held = hold.get();
        return held != null && held.test(topic);
    }

    @Nullable Throwable injectedFailure(String topic) {
        Function<String, @Nullable Throwable> injector = failures.get();
        return injector != null ? injector.apply(topic) : null;
    }

    /** Rolls a commit back as if the node had crashed right before it. */
    static final class LostCommit extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    boolean mayLoseCommits() {
        return loseCommit.get() != null;
    }

    <T> void maybeLoseCommit(String topic, List<ActiveTaskHandle<T>> tasks) {
        BiPredicate<String, List<Long>> lose = loseCommit.get();
        if (lose != null && lose.test(topic, tasks.stream().map(ActiveTaskHandle::id).toList())) {
            throw new LostCommit();
        }
    }

    // ---- clock ----

    /**
     * Moves the simulated clock without losing the node's lease, then runs the housekeeping that this makes due. When
     * the clock goes back, no tick may run in between that sees the new lease with the old clock.
     */
    public void advanceSimulatedClock(Duration delta, Runnable advanceClockOffset) {
        boolean backwards = delta.isNegative();
        engine.housekeeper.ticking.lock();
        engine.lease.lock.lock();
        try {
            if (backwards) {
                advanceClockOffset.run();
            }
            long start = System.nanoTime();
            if (engine.lease.id > 0 && !engine.closed && !engine.lease.isFenced()) {
                engine.tx.heartbeat(conn -> engine.db.sql(SHIFT_LEASE).set("node", engine.lease.id)
                    .set("by_ms", delta.toMillis()).update(conn));
                engine.lease.renewed(start);
            }
            if (!backwards) {
                advanceClockOffset.run();
            }
        } finally {
            engine.lease.lock.unlock();
            engine.housekeeper.ticking.unlock();
        }
        engine.runHousekeepingOnce();
        engine.housekeeper.dueIn(Duration.ZERO);
    }

    public Duration nodeLease() {
        return engine.config.nodeLease();
    }

    // ---- database ----

    /** Removes every task and batch, and resumes paused topics. */
    public void purgeTaskStateForTests() {
        deleteAllRowsForTests(List.of("run_queue", "task_outcome", "task_batch", "admin_action"));
        engine.tx.tx(conn -> {
            try (var st = conn.createStatement()) {
                try (var rs = st.executeQuery("SELECT to_regclass('varde.rate_limit_bucket') IS NOT NULL")) {
                    if (rs.next() && rs.getBoolean(1)) {
                        st.execute("DELETE FROM varde.rate_limit_bucket");
                    }
                }
                return st.executeUpdate("UPDATE varde.topic SET paused_at = NULL WHERE paused_at IS NOT NULL");
            }
        });
    }

    public void deleteAllRowsForTests(List<String> tables) {
        engine.tx.tx(conn -> {
            try (var st = conn.createStatement()) {
                for (String table : tables) {
                    if (!table.matches("[a-z_][a-z0-9_]*")) {
                        throw new IllegalArgumentException("Not a plain table name: " + table);
                    }
                    st.execute("DELETE FROM varde." + table);
                }
            }
            return tables.size();
        });
    }

    public Optional<VardeEngine.NextScheduledRun> nextScheduledRun(String topic) {
        return engine.tx.auto(conn -> engine.db.sql(NEXT_RUN).set("topic", topic).list(conn,
            rs -> new VardeEngine.NextScheduledRun(Db.time(rs, "run_at"), Db.time(rs, "now")))).stream().findFirst();
    }

    /** Whether a task is ready that nothing on its key holds back. */
    public boolean hasClaimableReadyWork(String topic) {
        return engine.tx.auto(conn -> engine.db.sql(CLAIMABLE).set("topic", topic).exists(conn));
    }

    public List<VardeAdmin.TaskSummary> lineage(long rootTaskId) {
        return new EngineAdmin(engine).lineageOf(rootTaskId, Integer.MAX_VALUE);
    }

    // ---- workers ----

    private Stream<TopicWorker<?>> workers(String topic) {
        return engine.workers.values().stream().filter(worker -> worker.topic.equals(topic));
    }

    /** Whether nothing runs, commits or claims. */
    public boolean isQuiescent() {
        return engine.workers.values().stream().noneMatch(TopicWorker::isBusy) && engine.activeTasks.isEmpty();
    }

    public boolean hasInFlightWorkers() {
        return engine.workers.values().stream().anyMatch(worker -> worker.inFlight.get() > 0);
    }

    public boolean hasInFlightWorkers(String topic) {
        return workers(topic).anyMatch(worker -> worker.inFlight.get() > 0);
    }

    public boolean hasBusyWorkers(String topic) {
        return workers(topic).anyMatch(TopicWorker::isBusy);
    }

    /** Whether any unheld worker (for {@code topic}, or any topic when null) is claiming, running, or committing. */
    public boolean hasBusyUnheldWorkers(@Nullable String topic) {
        if (topic != null) {
            return !engine.isTopicHeld(topic) && hasBusyWorkers(topic);
        }
        return engine.workers.values().stream()
            .anyMatch(worker -> !engine.isTopicHeld(worker.topic) && worker.isBusy());
    }

    public boolean hasInFlightWorkersOtherThan(String topic) {
        return engine.workers.values().stream().anyMatch(worker -> !worker.topic.equals(topic) && worker.isBusy());
    }

    public long totalClaimsCount() {
        return engine.workers.values().stream().mapToLong(worker -> worker.claims.get()).sum();
    }

    /** Monotonic count of task claims and completions on this node, for race-free quiescence checks. */
    public long totalActivityCount() {
        return engine.workers.values().stream()
            .mapToLong(worker -> worker.claims.get() + worker.completions.get()).sum();
    }

    public long claimedCount(String topic) {
        return workers(topic).mapToLong(worker -> worker.claims.get()).sum();
    }

    public void wakeAllWorkers() {
        engine.wakeAll();
    }

    /** How long claim gates still hold back the topic's every worker. */
    public Optional<Duration> claimGateDeferDelay(String topic) {
        return workers(topic).findFirst().flatMap(TopicWorker::gatedUntil)
            .map(until -> Duration.between(engine.now(), until)).filter(Duration::isPositive);
    }

    // ---- steering ----

    /** Topics that match claim only with a step permit. Returns the predicate that this one replaces. */
    public @Nullable Predicate<String> setTopicHold(@Nullable Predicate<String> holdPredicate) {
        Predicate<String> previous = hold.getAndSet(holdPredicate);
        engine.wakeAll();
        return previous;
    }

    /** Lets a held topic claim once. */
    public void grantStepPermit(String topic) {
        stepPermits.computeIfAbsent(topic, _ -> new AtomicInteger()).incrementAndGet();
        engine.wakeAll();
    }

    public int stepPermitsLeft(String topic) {
        AtomicInteger permits = stepPermits.get(topic);
        return permits != null ? permits.get() : 0;
    }

    public int revokeStepPermits(String topic) {
        AtomicInteger permits = stepPermits.get(topic);
        return permits != null ? permits.getAndSet(0) : 0;
    }

    /** Commits that the predicate picks, by topic and task ids, roll back as if the node had crashed. */
    public void setLoseCommitPredicate(@Nullable BiPredicate<String, List<Long>> predicate) {
        loseCommit.set(predicate);
    }

    /** Tasks fail with what the injector returns for their topic, instead of running. */
    public void setFailureInjector(@Nullable Function<String, @Nullable Throwable> injector) {
        failures.set(injector);
    }

    public void clearFailureInjector(Function<String, @Nullable Throwable> injector) {
        failures.compareAndSet(Objects.requireNonNull(injector, "injector"), null);
    }

    public void addPushCaptureListener(VardeEngine.PushCaptureListener listener) {
        pushListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    public void removePushCaptureListener(VardeEngine.PushCaptureListener listener) {
        pushListeners.remove(listener);
    }
}
