package io.github.khopland.varde.engine;

import io.github.khopland.varde.RetentionPurgeCallback;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * Makes due tasks ready, expires tasks and takes over from nodes that died, as soon as the next of those is due, and
 * twice a minute sweeps up everything that is not urgent. The leader does this for all. The others only do what they know of
 * themselves, such as the retry of a task that failed there, and look a little later whether the leader has done the rest.
 */
final class Housekeeper {

    private static final int BATCH = 500;
    private static final int PURGE_BATCH = 5_000;
    static final long MAX_SLEEP_MS = 30_000L;
    /** How much later than the leader the others look, plus up to as much again so that they don't all do so at once. */
    static final long STANDBY_MS = 1_000L;
    /** How soon it looks again at a task that someone has locked. */
    private static final long LOCKED_MS = 1_000L;
    private static final Duration SWEEP_INTERVAL = Duration.ofSeconds(30);
    /** How often the others sweep, in case the leader renews its lease but gets nothing else done. */
    private static final Duration STANDBY_SWEEP_INTERVAL = Duration.ofMinutes(5);

    private static final Sql PROMOTE = Sql.load("housekeeping/promote");
    private static final Sql NEXT_WAKE = Sql.load("housekeeping/next_wake");
    private static final Sql PURGE = Sql.load("housekeeping/purge");
    private static final Sql LEFT_BEHIND = Sql.load("topic/left_behind");
    private static final Sql PRUNE_NODES = Sql.load("node/prune");
    private static final Sql PRUNE_ACTIONS = Sql.load("action/prune");

    private final VardeEngine engine;
    /** Held while a tick runs. */
    final ReentrantLock ticking = new ReentrantLock(true);
    /** Claims that a takeover left because someone has locked the task. The sweep only finds them for so long after a node stopped. */
    private final Set<TaskStore.Held> locked = ConcurrentHashMap.newKeySet();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition sooner = lock.newCondition();
    /** When the loop looks again, as nanoTime; guarded by lock. */
    private long wakeAt = System.nanoTime();
    /** As nanoTime, or null before the first. */
    private @Nullable Long sweepStartedAt;
    private boolean swept;

    Housekeeper(VardeEngine engine) {
        this.engine = engine;
    }

    private record Tick(int promoted, int expired, int requeued, Instant now, @Nullable Instant wakeAt) {
        boolean isFull() {
            return Math.max(promoted, expired) >= BATCH;
        }
    }

    /** Something is due at {@code runAt}. */
    void dueAt(Instant runAt) {
        dueIn(until(runAt));
    }

    Duration until(Instant runAt) {
        return Duration.between(engine.now(), runAt);
    }

    /** Takes these over once nobody locks them any more. */
    void tryAgain(Collection<TaskStore.Held> claims) {
        if (!claims.isEmpty()) {
            locked.addAll(claims);
            dueIn(Duration.ofMillis(LOCKED_MS));
        }
    }

    /** Another node has pushed something that is due then, and does no housekeeping itself. */
    void heardOfDueAt(Instant runAt) {
        dueIn(until(runAt).plusMillis(standbyMs()));
    }

    private long standbyMs() {
        return engine.lease.isLeader() ? 0L : STANDBY_MS + ThreadLocalRandom.current().nextLong(STANDBY_MS);
    }

    private boolean isSweepDue() {
        return sweepStartedAt == null || isSweepDue(System.nanoTime() - sweepStartedAt, engine.lease.isLeader());
    }

    static boolean isSweepDue(long nanosSinceLast, boolean leader) {
        return nanosSinceLast >= (leader ? SWEEP_INTERVAL : STANDBY_SWEEP_INTERVAL).toNanos();
    }

    void dueIn(Duration delay) {
        long at = System.nanoTime() + Math.clamp(delay.toMillis(), 0L, MAX_SLEEP_MS) * 1_000_000L;
        lock.lock();
        try {
            if (at - wakeAt < 0) {
                wakeAt = at;
                sooner.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    void loop() {
        while (!engine.isStopping()) {
            planWake(MAX_SLEEP_MS);
            long sleepMs = 1_000L;
            try {
                Tick tick = tick();
                if (!tick.isFull()) {
                    long untilWake = tick.wakeAt != null ? Duration.between(tick.now, tick.wakeAt).toMillis() + 1 : MAX_SLEEP_MS;
                    // What is overdue, and still there, is locked
                    sleepMs = untilWake < -100L ? LOCKED_MS : Math.clamp(untilWake, 20L, MAX_SLEEP_MS);
                    sleepMs += ThreadLocalRandom.current().nextLong(Math.min(100L, sleepMs / 20) + 1) + standbyMs();
                    if (isSweepDue()) {
                        dueIn(Duration.ofMillis(sleepMs)); // counts from now, however long the sweep takes
                        sweepStartedAt = System.nanoTime();
                        sweep();
                    }
                } else {
                    sleepMs = 0L;
                }
            } catch (Throwable e) {
                if (!engine.isStopping()) {
                    VardeEngine.log.warn("Housekeeping failed: {}", e.toString());
                }
            }
            dueIn(Duration.ofMillis(sleepMs));
            lock.lock();
            try {
                while (wakeAt - System.nanoTime() > 0 && !engine.isStopping()) {
                    sooner.awaitNanos(wakeAt - System.nanoTime());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }
        }
    }

    private void planWake(long millis) {
        lock.lock();
        try {
            wakeAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        } finally {
            lock.unlock();
        }
    }

    private Tick tick() {
        ticking.lock();
        try {
            List<TaskStore.Effect> effects = new ArrayList<>();
            List<TaskStore.Settled> settled = new ArrayList<>();
            List<TaskStore.Held> left = List.copyOf(locked);
            List<TaskStore.Held> stillLocked = new ArrayList<>();
            List<Db.Call> calls = new ArrayList<>(List.of(engine.db.planSettings(),
                engine.db.sql(TaskStore.EXPIRE).set("limit", BATCH), engine.db.sql(PROMOTE).set("limit", BATCH),
                engine.tasks.settleDeadNodes(), engine.db.sql(NEXT_WAKE)));
            if (!left.isEmpty()) {
                calls.add(4, engine.tasks.settleLost(left));
            }
            Tick tick = engine.tx.auto(conn -> {
                try (Db.Results results = engine.db.run(conn, calls)) {
                    results.skip();
                    TaskStore.Effect expired = TaskStore.Effect.of(results.list(TaskStore.Effect::read));
                    TaskStore.Effect promoted = TaskStore.Effect.of(results.list(TaskStore.Effect::read));
                    effects.addAll(List.of(expired, promoted));
                    for (int i = 4; i < calls.size(); i++) {
                        TaskStore.Takeover takeover = TaskStore.Takeover.read(results);
                        settled.addAll(takeover.settled());
                        stillLocked.addAll(takeover.locked());
                    }
                    return results.list(rs -> new Tick(promoted.tasks(), expired.tasks(), settled.size(),
                        Db.time(rs, "now"), Db.instant(rs, "wake_at"))).getFirst();
                }
            });
            left.forEach(locked::remove);
            tryAgain(stillLocked);
            effects.forEach(engine::afterEffect);
            engine.afterSettled(settled);
            if (tick.promoted + tick.expired + tick.requeued > 0) {
                engine.observe(() -> engine.config.observer().onHousekeep(tick.promoted, tick.expired, tick.requeued));
            }
            return tick;
        } finally {
            ticking.unlock();
        }
    }

    /** One tick; returns how many tasks changed. */
    int runOnce() {
        Tick tick = tick();
        return tick.promoted + tick.expired + tick.requeued;
    }

    /** Everything that can wait half a minute. */
    void sweep() {
        boolean first = !swept;
        attempt("Taking over from stopped nodes", () -> {
            TaskStore.Takeover takeover = engine.tx.auto(conn -> engine.tasks.settleNodeless(conn, swept ? -1 : 0));
            swept = true;
            tryAgain(takeover.locked());
            engine.afterSettled(takeover.settled());
        });
        attempt("Realigning topics", () -> {
            long after = 0L;
            TopicStore.RealignBatch batch;
            do {
                long cursor = after;
                batch = engine.tx.tx(conn -> engine.topicStore.realignBatch(conn, cursor, TopicStore.REALIGN_BATCH_SIZE));
                after = batch.lastId();
            } while (batch.updated() == TopicStore.REALIGN_BATCH_SIZE && goOnAfterWhatIsDue());
        });
        attempt("Completing batches", this::completeBatches);
        attempt("Finishing cancelled batches", () -> cancelBatches(this::goOnAfterWhatIsDue));
        attempt("Purging finished tasks", () -> purge(this::goOnAfterWhatIsDue));
        if (first) {
            attempt("Deleting what is left of deleted topics", this::purgeDeletedTopics);
        }
        attempt("Pruning nodes and batches", this::prune);
        attempt("Looking for unhandled topics", () -> engine.unhandled.warn(true));
    }

    /** Between two batches of a long sweep, which would otherwise hold up retries and scheduled tasks until it is done. */
    private boolean goOnAfterWhatIsDue() {
        try {
            while (!engine.isStopping()) {
                if (!tick().isFull()) {
                    return true;
                }
            }
        } catch (RuntimeException e) {
            // The loop tries again. What is left of deleted topics would wait for another node to start
            VardeEngine.log.warn("Looking for what is due failed: {}", e.toString());
        }
        return !engine.isStopping();
    }

    private void attempt(String what, Runnable work) {
        if (engine.isStopping()) {
            return;
        }
        try {
            work.run();
        } catch (Throwable e) {
            VardeEngine.log.warn("{} failed: {}", what, e.toString());
        }
    }

    int completeBatches() {
        TaskStore.Effect completed = engine.tx.auto(conn -> engine.batchStore.complete(conn, null));
        engine.afterEffect(completed);
        return completed.tasks();
    }

    int cancelBatches() {
        return cancelBatches(() -> !engine.isStopping());
    }

    private int cancelBatches(BooleanSupplier goOn) {
        int total = 0;
        int cancelled;
        do {
            TaskStore.Effect effect = engine.tx.auto(conn -> engine.batchStore.cancelWaiting(conn, BatchStore.CANCEL_LIMIT));
            engine.afterEffect(effect);
            cancelled = effect.tasks();
            total += cancelled;
        } while (cancelled == BatchStore.CANCEL_LIMIT && goOn.getAsBoolean());
        return total;
    }

    /** Removes finished tasks that outlived their topic's retention, in batches; returns how many. */
    int purge() {
        return purge(() -> !engine.isStopping());
    }

    private int purge(BooleanSupplier goOn) {
        int total = 0;
        int removed;
        do {
            removed = engine.tx.tx(this::purgeBatch);
            total += removed;
        } while (removed >= PURGE_BATCH && goOn.getAsBoolean());
        return total;
    }

    private record Purged(String topic, int outcome, Instant cutoff) {}

    private int purgeBatch(Connection conn) throws SQLException {
        Map<Purged, List<Long>> purged = new LinkedHashMap<>();
        List<Integer> rows = engine.db.sql(PURGE).set("limit", PURGE_BATCH).list(conn, rs -> {
            int outcome = rs.getInt("outcome");
            if (outcome != 0) {
                purged.computeIfAbsent(new Purged(rs.getString("topic"), outcome, Db.time(rs, "cutoff")), _ -> new ArrayList<>())
                    .add(rs.getLong("task_id"));
            }
            return outcome;
        });
        for (Map.Entry<Purged, List<Long>> entry : purged.entrySet()) {
            Purged key = entry.getKey();
            boolean dead = key.outcome == TaskStore.DEAD;
            RetentionPurgeCallback.PurgeBatch batch = new RetentionPurgeCallback.PurgeBatch(key.topic,
                dead ? RetentionPurgeCallback.Target.DEAD_LETTER : RetentionPurgeCallback.Target.OUTCOME,
                dead ? null : Codes.outcome(key.outcome), entry.getValue(), key.cutoff);
            List<RetentionPurgeCallback> callbacks = Stream.concat(engine.config.globalPurgeCallbacks().stream(),
                engine.config.topicPurgeCallbacks().getOrDefault(key.topic, List.of()).stream()).toList();
            for (RetentionPurgeCallback callback : callbacks) {
                callback.onPurge(SchemaJdbc.unwrap(conn), batch);
            }
        }
        return rows.size();
    }

    /** Goes on where a node stopped that was deleting a topic. */
    private void purgeDeletedTopics() {
        for (int topic : engine.tx.auto(conn -> engine.db.sql(LEFT_BEHIND).list(conn, rs -> rs.getInt(1)))) {
            int removed;
            do {
                removed = engine.tx.auto(conn -> engine.db.sql(EngineAdmin.DELETE_HISTORY)
                    .set("topic", topic).set("limit", PURGE_BATCH).list(conn, rs -> rs.getInt(1))).size();
            } while (removed == PURGE_BATCH && goOnAfterWhatIsDue());
        }
    }

    int prune() {
        return engine.tx.auto(conn ->
            engine.db.sql(PRUNE_NODES).set("retention_ms", engine.config.nodeRetention().toMillis()).update(conn)
                + engine.batchStore.prune(conn, engine.config.batchRetention(), PURGE_BATCH)
                + engine.db.sql(PRUNE_ACTIONS).set("retention", EngineSupport.micros(engine.config.adminHistoryRetention()))
                    .set("limit", PURGE_BATCH).update(conn));
    }

    /** Interrupts tasks whose batch deadline has passed. */
    void sweepDeadlines() {
        for (ActiveTaskHandle<?> task : engine.activeTasks.values()) {
            if (task.deadline.pass()) {
                task.interruptForDeadline();
            }
        }
    }
}
