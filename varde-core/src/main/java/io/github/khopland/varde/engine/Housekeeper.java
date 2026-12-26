package io.github.khopland.varde.engine;

import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * Makes due tasks ready, expires tasks and takes over from nodes that died, as soon as the next of those is due, and
 * twice a minute sweeps up everything that is not urgent. Every node does this; they share the work row by row.
 */
final class Housekeeper {

    private static final int BATCH = 500;
    private static final int PURGE_BATCH = 5_000;
    private static final long MAX_SLEEP_MS = 30_000L;

    private static final Sql PROMOTE = Sql.load("housekeeping/promote");
    private static final Sql NEXT_WAKE = Sql.load("housekeeping/next_wake");
    private static final Sql PURGE = Sql.load("housekeeping/purge");
    private static final Sql MERGING = Sql.load("topic/merging");
    private static final Sql MERGE_TASKS = Sql.load("topic/merge_tasks");
    private static final Sql MERGE_OUTCOMES = Sql.load("topic/merge_outcomes");
    private static final Sql MERGE_BATCHES = Sql.load("topic/merge_batches");
    private static final Sql IS_EMPTY = Sql.load("topic/is_empty");
    private static final Sql LEFT_BEHIND = Sql.load("topic/left_behind");
    private static final Sql AUTO_REVIVE = Sql.load("task/copy", "source", "{{> task/dead_source}}",
        "pick", "{{> housekeeping/revivable}}", "revives", "COALESCE((o.system_meta ->> 'auto_revives')::int, 0) + 1");
    private static final Sql PRUNE_NODES = Sql.load("node/prune");
    private static final Sql PRUNE_ACTIONS = Sql.load("action/prune");

    private final VardeEngine engine;
    /** Held while a tick runs. */
    final ReentrantLock ticking = new ReentrantLock(true);
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition sooner = lock.newCondition();
    /** When the loop looks again, as nanoTime; guarded by lock. */
    private long wakeAt = System.nanoTime();
    private long sweepAt = System.nanoTime();
    private boolean swept;
    /** Topics that have been emptied into others. Only the sweep uses it. */
    private final Set<Integer> merged = new HashSet<>();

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
                    sleepMs = Math.clamp(untilWake, 20L, sweepEveryMs());
                    sleepMs += ThreadLocalRandom.current().nextLong(Math.min(100L, sleepMs / 20) + 1);
                    if (System.nanoTime() - sweepAt >= 0) {
                        sweepAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(sweepEveryMs());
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

    /** Dead letters that revive after a few seconds need more than two sweeps a minute. */
    private long sweepEveryMs() {
        long every = MAX_SLEEP_MS;
        for (InternalTopic<?> topic : engine.topics.values()) {
            TopicOptions options = topic.options();
            if (options != null && options.deadLetterAutoRevive() != null) {
                every = Math.clamp(options.deadLetterAutoRevive().after().toMillis(), 1_000L, every);
            }
        }
        return every;
    }

    private Tick tick() {
        ticking.lock();
        try {
            List<TaskStore.Effect> effects = new ArrayList<>();
            List<TaskStore.Settled> settled = new ArrayList<>();
            Tick tick = engine.tx.auto(conn -> {
                try (Db.Results results = engine.db.run(conn, List.of(engine.db.planSettings(),
                        engine.db.sql(TaskStore.EXPIRE).set("limit", BATCH), engine.db.sql(PROMOTE).set("limit", BATCH),
                        engine.tasks.settleDeadNodes(), engine.db.sql(NEXT_WAKE)))) {
                    results.skip();
                    TaskStore.Effect expired = TaskStore.Effect.of(results.list(TaskStore.Effect::read));
                    TaskStore.Effect promoted = TaskStore.Effect.of(results.list(TaskStore.Effect::read));
                    effects.addAll(List.of(expired, promoted));
                    settled.addAll(results.list(TaskStore.Settled::read));
                    return results.list(rs -> new Tick(promoted.tasks(), expired.tasks(), settled.size(),
                        Db.time(rs, "now"), Db.instant(rs, "wake_at"))).getFirst();
                }
            });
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

    /** One tick and the revives that are due; returns how many tasks changed. */
    int runOnce() {
        Tick tick = tick();
        return tick.promoted + tick.expired + tick.requeued + autoRevive();
    }

    /** Everything that can wait half a minute. */
    void sweep() {
        boolean first = !swept;
        attempt("Taking over from stopped nodes", () -> {
            engine.afterSettled(engine.tx.auto(conn -> engine.tasks.settleNodeless(conn, swept ? -1 : 0)));
            swept = true;
        });
        attempt("Realigning topics", () -> engine.tx.<@Nullable Void>tx(conn -> {
            engine.topicStore.realign(conn);
            return null;
        }));
        attempt("Merging renamed topics", this::mergeTopics);
        attempt("Completing batches", this::completeBatches);
        attempt("Reviving dead letters", this::autoRevive);
        attempt("Purging finished tasks", this::purge);
        if (first) {
            attempt("Deleting what is left of deleted topics", this::purgeDeletedTopics);
        }
        attempt("Pruning nodes and batches", this::prune);
        attempt("Looking for unhandled topics", () -> engine.unhandled.warn(true));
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

    private record Merging(int id, int target, boolean handled, boolean waiting) {}

    /** Moves the tasks of topics whose names are now aliases of others, once no node runs them under the old name. */
    void mergeTopics() {
        engine.tx.<@Nullable Void>auto(conn -> {
            engine.topicStore.retire(conn);
            return null;
        });
        List<Merging> topics = engine.tx.auto(conn -> engine.db.sql(MERGING).list(conn, rs ->
            new Merging(rs.getInt("id"), rs.getInt("target"), rs.getBoolean("handled"), rs.getBoolean("waiting"))));
        for (Merging topic : topics) {
            if (topic.handled) {
                merged.remove(topic.id);
            } else if (topic.waiting || !merged.contains(topic.id)) {
                // Tasks last: while one is left, the next sweep does it all again
                engine.tx.auto(conn -> engine.db.sql(MERGE_BATCHES).set("topic", topic.id).update(conn));
                move(MERGE_OUTCOMES, topic.id);
                if (move(MERGE_TASKS, topic.id) > 0) {
                    engine.announce(List.of(topic.target));
                    dueIn(Duration.ZERO); // for retries among them, which only the node that stopped knew of
                }
                List<Boolean> empty = engine.tx.auto(conn ->
                    engine.db.sql(IS_EMPTY).set("topic", topic.id).list(conn, rs -> rs.getBoolean(1)));
                if (empty.getFirst()) {
                    merged.add(topic.id);
                }
            }
        }
    }

    private int move(Sql piece, int topic) {
        int total = 0;
        int moved;
        do {
            moved = engine.tx.auto(conn ->
                engine.db.sql(piece).set("topic", topic).set("limit", PURGE_BATCH).list(conn, _ -> true)).size();
            total += moved;
        } while (moved == PURGE_BATCH && !engine.isStopping());
        return total;
    }

    int completeBatches() {
        TaskStore.Effect completed = engine.tx.auto(conn -> engine.batchStore.complete(conn, null));
        engine.afterEffect(completed);
        return completed.tasks();
    }

    int autoRevive() {
        List<Integer> topics = engine.tx.auto(conn ->
            engine.db.sql(AUTO_REVIVE).set("limit", BATCH).set("start_at", null).set("step_us", null).set("burst", null)
                .list(conn, rs -> rs.getInt("topic_id")));
        engine.announce(topics);
        return topics.size();
    }

    /** Removes finished tasks that outlived their topic's retention, in batches; returns how many. */
    int purge() {
        int total = 0;
        int removed;
        do {
            removed = engine.tx.tx(this::purgeBatch);
            total += removed;
        } while (removed >= PURGE_BATCH && !engine.isStopping());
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
                dead ? null : VardeAdmin.Outcome.fromCode((short) key.outcome), entry.getValue(), key.cutoff);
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
            } while (removed == PURGE_BATCH && !engine.isStopping());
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
