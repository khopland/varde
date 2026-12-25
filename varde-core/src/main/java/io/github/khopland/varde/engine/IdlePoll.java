package io.github.khopland.varde.engine;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Finds the tasks that no wake-up told of, such as those pushed with plain SQL or while the {@code LISTEN} connection is
 * down. One statement looks for every topic that has an idle slot, so that a node with many topics is as quiet as one with
 * few.
 */
final class IdlePoll {

    private static final long MAX_SLEEP_NANOS = TimeUnit.MINUTES.toNanos(1);
    private static final Sql READY = Sql.load("claim/ready_topics");

    private final VardeEngine engine;
    private final NanoClock clock;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition sooner = lock.newCondition();
    /** When the loop looks again, as nanoTime; written under lock. */
    private volatile long wakeAt;
    /** After a failed poll, slots running dry must not pull the retry earlier than this. */
    private volatile boolean backingOff;
    private long backoffUntil;

    IdlePoll(VardeEngine engine) {
        this(engine, NanoClock.SYSTEM);
    }

    IdlePoll(VardeEngine engine, NanoClock clock) {
        this.engine = engine;
        this.clock = clock;
        this.wakeAt = clock.nanoTime();
    }

    /** A topic is to be polled at this nanoTime. Slots call this whenever they run dry, so it is cheap when that is no news. */
    void dueAt(long at) {
        if (!backingOff && at - wakeAt >= 0) {
            return;
        }
        lock.lock();
        try {
            long target = backingOff && at - backoffUntil < 0 ? backoffUntil : at;
            if (target - wakeAt < 0) {
                wakeAt = target;
                sooner.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    void loop() {
        while (!engine.isStopping()) {
            lock.lock();
            try {
                backingOff = false;
                wakeAt = clock.nanoTime() + MAX_SLEEP_NANOS; // slots that run dry from now on make it sooner
            } finally {
                lock.unlock();
            }
            try {
                poll();
                engine.workers.values().forEach(worker -> worker.nextPoll().ifPresent(this::dueAt));
            } catch (Throwable e) {
                if (!engine.isStopping()) {
                    VardeEngine.log.warn("Looking for tasks failed: {}", e.toString());
                }
                backOffAfterFailure();
            }
            lock.lock();
            try {
                while (wakeAt - clock.nanoTime() > 0 && !engine.isStopping()) {
                    sooner.awaitNanos(wakeAt - clock.nanoTime());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }
        }
    }

    /** Delays the next poll by one second and prevents idle slots from preempting that backoff. */
    void backOffAfterFailure() {
        long retryAt = clock.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        lock.lock();
        try {
            backingOff = true;
            backoffUntil = retryAt;
            wakeAt = retryAt;
        } finally {
            lock.unlock();
        }
    }

    /** Package-private for deterministic simulation tests. */
    long wakeAtNanos() {
        return wakeAt;
    }

    private void poll() {
        long now = clock.nanoTime();
        List<TopicWorker<?>> workers = List.copyOf(engine.workers.values());
        if (!engine.mayClaim() || workers.stream().noneMatch(worker -> isDue(worker, now))) {
            return;
        }
        // Those that are due soon come along, so that topics with the same interval end up in the same statement
        Map<TopicWorker<?>, Long> cursors = new LinkedHashMap<>();
        workers.stream().filter(worker -> isDue(worker, now + worker.pollInterval().toNanos() / 2))
            .forEach(worker -> cursors.put(worker, worker.startPoll(now)));
        Set<Integer> ready = new HashSet<>(engine.tx.<List<Integer>>auto(conn -> {
            Db.Call look = engine.db.sql(READY).set("topics", cursors.keySet().stream().map(worker -> worker.topicId).toList())
                .set("cursors", List.copyOf(cursors.values()));
            try (Db.Results results = engine.db.run(conn, List.of(engine.db.planSettings(), look))) {
                results.skip();
                return results.list(rs -> rs.getInt(1));
            }
        }));
        cursors.forEach((worker, cursor) -> worker.polled(cursor, ready.contains(worker.topicId)));
    }

    private static boolean isDue(TopicWorker<?> worker, long now) {
        OptionalLong at = worker.nextPoll();
        return at.isPresent() && at.getAsLong() - now <= 0;
    }
}
