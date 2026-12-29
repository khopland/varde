package io.github.khopland.varde.engine;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeAdmin;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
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
    private final AtomicReference<@Nullable TaskProbe> probe = new AtomicReference<>();
    private final List<VardeEngine.PushCaptureListener> pushListeners = new CopyOnWriteArrayList<>();

    EngineTestHooks(VardeEngine engine) {
        this.engine = engine;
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

        /** How to put the tasks back, or 0 if only some of them are lost: then each must commit on its own. */
        final int kind;

        LostCommit(int kind) {
            this.kind = kind;
        }
    }

    boolean mayLoseCommits() {
        return loseCommit.get() != null || probe.get() != null;
    }

    <T> void maybeLoseCommit(String topic, List<ActiveTaskHandle<T>> tasks) {
        BiPredicate<String, List<Long>> lose = loseCommit.get();
        if (lose != null && lose.test(topic, tasks.stream().map(ActiveTaskHandle::id).toList())) {
            throw new LostCommit(-1);
        }
        TaskProbe asked = probe.get();
        if (asked != null) {
            List<TaskProbe.Fate> fates = tasks.stream()
                .map(task -> asked.commit(task, Objects.requireNonNullElse(task.decision, Decision.success()))).distinct().toList();
            if (fates.size() > 1) {
                throw new LostCommit(0);
            } else if (!fates.contains(TaskProbe.Fate.KEPT)) {
                throw new LostCommit(fates.contains(TaskProbe.Fate.NODE_DIED) ? -4 : -1);
            }
        }
    }

    @Nullable Duration postponed(Task<?> task) {
        TaskProbe asked = probe.get();
        return asked == null ? null : asked.postpone(task);
    }

    // ---- where code runs ----

    /** The tasks that the code on a thread belongs to, and who wants to know. */
    public record Here(TaskProbe probe, List<Task<?>> tasks) {}

    private static final ScopedValue<Here> HERE = ScopedValue.newInstance();

    /** What runs on this thread, or null if that is no task's code or nobody wants to know. */
    public static @Nullable Here here() {
        if (HERE.isBound()) {
            return HERE.get();
        }
        TaskProbe asked = TopicScope.currentOwner() instanceof VardeEngine engine ? engine.testHooks.probe.get() : null;
        if (asked == null) {
            return null;
        }
        Task<?> current = TopicScope.current();
        List<Task<?>> tasks = current != null ? List.of(current) : ((VardeEngine) Objects.requireNonNull(TopicScope.currentOwner()))
            .activeTasks.values().stream().filter(ActiveTaskHandle::runsHere).<Task<?>>map(task -> task).toList();
        return tasks.isEmpty() ? null : new Here(asked, tasks);
    }

    /** See {@link TaskProbe#reached}. {@code name} goes where {@code place} has {@code %s}. */
    public static void reached(String place, String name) {
        Here here = here();
        if (here != null) {
            here.probe.reached(here.tasks, place.replace("%s", name));
        }
    }

    /** Leaves code that must not go on, because the node that it runs on has died in a simulation. */
    public static void checkAlive() {
        Here here = here();
        if (here != null) {
            here.probe.reached(here.tasks, null);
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
        List<String> extensionTables = ServiceLoader.load(SchemaScripts.class, SchemaScripts.class.getClassLoader())
            .stream()
            .flatMap(provider -> provider.get().purgeableTables().stream())
            .distinct()
            .toList();
        engine.tx.tx(conn -> {
            try (var st = conn.createStatement()) {
                for (String table : extensionTables) {
                    if (!table.matches("[a-z_][a-z0-9_]*")) {
                        throw new IllegalArgumentException("Not a plain table name: " + table);
                    }
                    try (var rs = st.executeQuery("SELECT to_regclass('varde." + table + "') IS NOT NULL")) {
                        if (rs.next() && rs.getBoolean(1)) {
                            st.execute("DELETE FROM varde." + table);
                        }
                    }
                }
                return st.executeUpdate("""
                    UPDATE varde.topic SET paused_at = NULL, paused_reason = NULL, paused_by = NULL, concurrency = NULL
                    WHERE paused_at IS NOT NULL OR concurrency IS NOT NULL""");
            }
        });
    }

    /** Lets the node hear at once what the database says about its topics, such as their concurrency. */
    public void followTopics() {
        engine.lease.followTopics();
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

    /**
     * Seeds an exported task directly into {@code varde.run_queue}, preserving payload, headers, cursor,
     * saved {@code once} results, signals, {@code idempotencyKey}, {@code scheduledFor}, and {@code batchSummary}.
     *
     * @return the newly assigned task id in this test database
     */
    public long seedExportedTask(TaskExport export) {
        Objects.requireNonNull(export, "export");
        Map<String, String> systemMeta = AdminExport.toSystemMeta(export);
        short priority = export.priority() != null ? export.priority().shortValue() : 0;
        EncodedPush push = new EncodedPush(
            export.identifier(),
            export.contentType(),
            export.payloadBytes(),
            HeadersJson.encodeNullable(export.headers()),
            HeadersJson.encodeNullable(systemMeta),
            Insertion.APPEND,
            priority,
            null,
            null,
            null,
            null,
            null,
            null,
            export.parentId(),
            export.rootId(),
            false,
            null,
            null,
            false
        );
        List<Long> readyBatches = new ArrayList<>();
        long taskId = engine.tx.tx(conn -> {
            int topicId = engine.topicStore.idOf(conn, export.topic(), null);
            List<PushResult> results = engine.tasks.push(conn, topicId, List.of(push), true, readyBatches);
            return results.getFirst().taskId();
        });
        engine.announceReady(export.topic());
        return taskId;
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

    /** Follows the tasks that run from now on. Null ends it. */
    public void setProbe(@Nullable TaskProbe follower) {
        probe.set(follower);
    }

    /**
     * Ends the lease of this node, as after a long pause. It goes on as a new node, and what it runs is interrupted.
     *
     * <p>No tick may run before the node knows of it. The tick would put back what the old node holds, and the node could still
     * start tasks of a claim that commits after that. Those would wait for the next sweep, which takes up to half a minute.
     */
    public void loseLease() {
        engine.housekeeper.ticking.lock();
        try {
            engine.tx.heartbeat(conn -> engine.db.sql(SHIFT_LEASE).set("node", engine.lease.id)
                .set("by_ms", -engine.config.nodeLease().plusSeconds(1).toMillis()).update(conn));
            engine.lease.heartbeat();
        } finally {
            engine.housekeeper.ticking.unlock();
        }
        engine.housekeeper.dueIn(Duration.ZERO);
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
