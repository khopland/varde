package io.github.khopland.varde.engine;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.TaskStore.Claim;
import io.github.khopland.varde.engine.TaskStore.Committed;
import io.github.khopland.varde.engine.TaskStore.Decided;
import io.github.khopland.varde.engine.TaskStore.Settled;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PSQLState;

/** Commits what a topic's handlers decided, and claims the next tasks in the same round trip. */
final class Committer<T> {

    private static final String IN_COMMIT_HOOK = "inside a task.onCommit hook, where hooks added now never run: "
        + "write on the connection the hook is given";

    /**
     * The most round trips that run at once for slots which can share one. Two are easiest on a database next door, but
     * leave slots waiting when the network takes a millisecond; more than four only get in each other's way.
     */
    private static final int ROUND_TRIPS = 4;

    private final VardeEngine engine;
    private final TopicWorker<T> worker;
    private final ReentrantLock lock = new ReentrantLock();
    // Guarded by lock
    private int roundTrips;
    private final ArrayDeque<Request<T>> waiting = new ArrayDeque<>();
    /** The last key that a claim on a keyed topic looked at. */
    private final AtomicReference<String> cursor = new AtomicReference<>("");
    final FifoCursor fifoCursor = new FifoCursor();

    Committer(VardeEngine engine, TopicWorker<T> worker) {
        this.engine = engine;
        this.worker = worker;
    }

    /** {@code drained} when no more tasks could start now, {@code passed} when a claim that starts over may still find some. */
    record Turn(List<ClaimedRow> claimed, boolean drained, boolean passed) {}

    /** What a slot wants committed and claimed. It gets a null turn when it must do that itself. */
    private record Request<T>(List<ActiveTaskHandle<T>> done, int limit, CompletableFuture<@Nullable Turn> turn) {}

    /**
     * Commits {@code done} and claims up to {@code limit} tasks; either may be nothing. Slots that have to wait for a
     * round trip share the next one.
     */
    Turn turn(List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, int limit) {
        if (contexts != null || isTransactional(done)) {
            return turnAlone(done, contexts, limit);
        }
        Request<T> mine = new Request<>(done, limit, new CompletableFuture<>());
        lock.lock();
        try {
            if (roundTrips < ROUND_TRIPS) {
                roundTrips++;
                mine.turn.complete(null);
            } else {
                waiting.add(mine);
            }
        } finally {
            lock.unlock();
        }
        try {
            Turn turn = mine.turn.join();
            return turn != null ? turn : share(mine);
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException cause ? cause : e;
        }
    }

    /** Makes a round trip for one slot and for all that wait now, then leaves the next one to the first that waits by then. */
    private Turn share(Request<T> mine) {
        List<Request<T>> requests = new ArrayList<>(List.of(mine));
        lock.lock();
        try {
            requests.addAll(waiting);
            waiting.clear();
        } finally {
            lock.unlock();
        }
        List<Request<T>> others = requests.subList(1, requests.size());
        try {
            Turn all = turnAlone(requests.stream().flatMap(r -> r.done.stream()).toList(), null,
                requests.stream().mapToInt(Request::limit).sum());
            int from = Math.min(mine.limit, all.claimed.size());
            Turn first = new Turn(all.claimed.subList(0, from), all.drained, all.passed);
            for (Request<T> request : others) {
                int to = Math.min(from + request.limit, all.claimed.size());
                request.turn.complete(new Turn(all.claimed.subList(from, to), all.drained, all.passed));
                from = to;
            }
            return first;
        } catch (Throwable t) {
            others.forEach(request -> request.turn.completeExceptionally(t));
            throw t;
        } finally {
            lock.lock();
            try {
                Request<T> next = waiting.poll();
                if (next != null) {
                    next.turn.complete(null);
                } else {
                    roundTrips--;
                }
            } finally {
                lock.unlock();
            }
        }
    }

    private boolean isTransactional(List<ActiveTaskHandle<T>> done) {
        return engine.testHooks.mayLoseCommits()
            || done.stream().anyMatch(t -> t.decision instanceof Decision.Success && t.needsTransaction());
    }

    private Turn turnAlone(List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, int limit) {
        Turn turn = done.isEmpty() ? null : commit(done, contexts, limit);
        while (turn == null || (!turn.drained && turn.claimed.isEmpty())) {
            if (limit == 0 || worker.isStopping()) {
                return new Turn(List.of(), true, false);
            }
            Claim claim = claim(limit);
            try {
                turn = turn(claim, engine.tx.retrying(true, worker::isStopping,
                    conn -> engine.tasks.commit(conn, List.of(), claim, worker.synchronousCommit && limitsKeys(claim))));
            } catch (VardeException e) {
                if (!lostRace(e)) {
                    engine.lease.suspectLost = true;
                    throw e;
                }
            }
        }
        return turn;
    }

    /** Returns tasks that did not start because this node stops. */
    void giveBack(List<ClaimedRow> claimed) {
        List<Decided> decisions = claimed.stream()
            .map(row -> new Decided(row.taskId(), row.claimToken(), (short) -5, null, 0L, false)).toList();
        engine.afterSettled(engine.tx.auto(conn -> engine.tasks.commit(conn, decisions, null, true)).settled().values());
    }

    private static boolean isReadyAgain(@Nullable Decision decision) {
        return Duration.ZERO.equals(decision instanceof Decision.Retry r ? r.retryAfter()
            : decision instanceof Decision.Later l ? l.delay() : null);
    }

    /**
     * Whether two runs of a task at once would break a promise. Otherwise a claim is not worth waiting for the disk: if
     * Postgres crashes right after it, the task just runs again.
     */
    private boolean limitsKeys(Claim claim) {
        return claim.ordering() == 1 || worker.options.maxConcurrencyPerKey() != null;
    }

    private Claim claim(int limit) {
        int ordering = worker.ordering;
        return new Claim(worker.topicId, ordering, worker.laneBlocking, engine.lease.id, limit,
            ordering == 0 ? Long.toString(fifoCursor.next()) : cursor.get());
    }

    private Turn turn(Claim claim, Committed committed) {
        List<ClaimedRow> claimed = committed.claimed();
        boolean full = claimed.size() == claim.limit();
        if (claim.ordering() == 0) {
            boolean passed = fifoCursor.claimed(Long.parseLong(claim.cursor()), claimed, claim.limit(), engine.now());
            return new Turn(claimed, !full, passed);
        }
        cursor.set(committed.cursor());
        return new Turn(claimed, !full && committed.wrapped() && claim.cursor().isEmpty(), false);
    }

    /** Another node took one of the keys first; the unique index let only one of us have it. */
    private static boolean lostRace(Throwable e) {
        return EngineSupport.hasSqlState(e, PSQLState.UNIQUE_VIOLATION.getState());
    }

    /** Commits the decisions, and claims in the same round trip if it can; returns null if it did not claim. */
    private @Nullable Turn commit(List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, int limit) {
        if (done.stream().anyMatch(task -> isReadyAgain(task.decision))) {
            fifoCursor.startOver();
        }
        long start = System.nanoTime();
        try {
            List<CommitHook> hooks = contexts != null ? contexts.commitHooks(succeeded(done)) : List.of();
            // Hooks should not run under the plan settings and locks of a claim
            if (limit > 0 && hooks.isEmpty() && !isTransactional(done)) {
                Claim claim = claim(limit);
                try {
                    return turn(claim, commitOnce(done, contexts, hooks, claim));
                } catch (Throwable e) {
                    EngineSupport.rethrowFatal(e);
                    engine.lease.suspectLost |= !lostRace(e);
                    VardeEngine.log.debug("Commit with a claim failed on topic {}, trying without: {}", worker.topic, e.getMessage());
                }
            }
            commitOnce(done, contexts, hooks, null);
        } catch (Throwable e) { // a hook of the application may throw anything
            EngineSupport.rethrowFatal(e);
            if (done.size() == 1 || !engine.mayCommit()) {
                lost(done, start, e);
                throw e;
            }
            VardeEngine.log.warn("Batch commit failed on topic {} ({}); committing its {} tasks one by one",
                worker.topic, e.toString(), done.size());
            for (ActiveTaskHandle<T> task : done) {
                List<ActiveTaskHandle<T>> one = List.of(task);
                long taskStart = System.nanoTime();
                try {
                    commitOnce(one, contexts, contexts != null ? contexts.commitHooks(succeeded(one)) : List.of(), null);
                } catch (Throwable failure) {
                    EngineSupport.rethrowFatal(failure);
                    VardeEngine.log.warn("Failed to commit task {} on topic {}: {}", task.id(), worker.topic, failure.toString());
                    lost(one, taskStart, failure);
                }
            }
        }
        return null;
    }

    private List<ActiveTaskHandle<T>> succeeded(List<ActiveTaskHandle<T>> done) {
        return done.stream().filter(t -> t.decision instanceof Decision.Success).toList();
    }

    private Committed commitOnce(
        List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, List<CommitHook> contextHooks, @Nullable Claim claim
    ) {
        long start = System.nanoTime();
        List<ActiveTaskHandle<T>> succeeded = succeeded(done);
        boolean transactional = !contextHooks.isEmpty() || isTransactional(done);
        List<Decided> decisions = done.stream().map(Committer::decide).toList();
        List<PushPath.Pushed> pushed = new ArrayList<>();
        Committed committed;
        try {
            // The handler is done, so wait for a database that is gone. With a claim, the caller tries again without it first
            Duration outage = claim == null ? engine.config.nodeLease() : Duration.ZERO;
            committed = engine.tx.retrying(!transactional, () -> !engine.mayCommit(), outage, conn -> {
                Committed result = engine.tasks.commit(conn, decisions, claim, worker.synchronousCommit);
                if (transactional) {
                    pushed.clear();
                    runHooks(conn, succeeded, contextHooks, result);
                    pushed.addAll(pushStaged(conn, succeeded));
                    engine.testHooks.maybeLoseCommit(worker.topic, done);
                }
                return result;
            });
        } catch (EngineTestHooks.LostCommit e) {
            committed = engine.tx.auto(conn -> engine.tasks.commit(conn, done.stream().map(t -> new Decided(t.id(), t.claimToken(),
                (short) -1, "Simulated pre-commit crash for deliverTwice", 0L, false)).toList(), null, true));
            report(done, Map.of(), start, new VardeException("Completion transaction rolled back"));
            return committed;
        }
        Map<Long, Settled> settled = committed.settled();
        succeeded.forEach(task -> task.closeStaged(null));
        pushed.forEach(engine.pushes::announce);
        engine.completeBatches(settled.values());
        report(done, settled, start, null);
        if (contexts != null) {
            contexts.afterCommit(succeeded.stream().filter(task -> settled.containsKey(task.id())).toList());
        }
        return committed;
    }

    private static Decided decide(ActiveTaskHandle<?> task) {
        int kind;
        String detail = null;
        Long delay = null;
        switch (Objects.requireNonNull(task.decision)) {
            case Decision.Success s -> {
                kind = 1;
                detail = s.detail();
            }
            case Decision.Cancelled _ -> kind = 2;
            case Decision.Filtered f -> {
                kind = 5;
                detail = f.reason();
            }
            case Decision.DeadLetter d -> {
                kind = TaskStore.DEAD;
                detail = EngineSupport.formatError(task.step(), d.cause());
            }
            case Decision.Retry r -> {
                kind = r.counted() ? 0 : -1;
                detail = EngineSupport.formatError(task.step(), r.cause());
                delay = r.retryAfter() != null ? EngineSupport.micros(r.retryAfter()) : null;
            }
            case Decision.Later l -> {
                kind = -2;
                delay = EngineSupport.micros(l.delay());
            }
            case Decision.Suspend s -> {
                kind = -3;
                detail = s.reason();
                delay = 0L;
            }
        }
        return new Decided(task.id(), task.claimToken(), (short) kind, detail != null ? EngineSupport.formatText(detail) : null,
            delay, kind == 1 && detail == null && task.row.lean());
    }

    private void runHooks(
        Connection conn, List<ActiveTaskHandle<T>> succeeded, List<CommitHook> contextHooks, Committed result
    ) throws SQLException {
        Connection hookConnection = SchemaJdbc.unwrap(conn);
        for (ActiveTaskHandle<T> task : succeeded) {
            task.beginCommit();
            if ((task.needsTransaction() || !contextHooks.isEmpty()) && !result.settled().containsKey(task.id())) {
                throw claimLost(task); // rolls back, so that the other tasks commit one by one without this one's writes
            }
            for (CommitHook hook : task.hooks()) {
                TopicScope.run(engine, task, () -> TopicScope.callWithoutStaging(IN_COMMIT_HOOK, () -> {
                    hook.onCommit(hookConnection);
                    return null;
                }));
            }
        }
        for (CommitHook hook : contextHooks) {
            hook.onCommit(hookConnection);
        }
    }

    private List<PushPath.Pushed> pushStaged(Connection conn, List<ActiveTaskHandle<T>> succeeded) throws SQLException {
        Map<String, PushPath.Prepared> byTopic = new LinkedHashMap<>();
        for (ActiveTaskHandle<T> task : succeeded) {
            for (ActiveTaskHandle.Staged staged : task.staged()) {
                byTopic.merge(staged.push().topic(), staged.push(), PushPath.Prepared::and);
            }
        }
        List<PushPath.Pushed> pushed = new ArrayList<>();
        for (PushPath.Prepared push : byTopic.values()) {
            pushed.add(engine.pushes.write(conn, push, true));
        }
        return pushed;
    }

    private static VardeException claimLost(ActiveTaskHandle<?> task) {
        return new VardeException("Claim fenced: task " + task.id() + " is no longer owned by this node");
    }

    private void lost(List<ActiveTaskHandle<T>> tasks, long start, Throwable cause) {
        engine.lease.suspectLost = true;
        report(tasks, Map.of(), start, cause);
    }

    /** Tells the housekeeper about retries, and observers and the health window about every task. */
    private void report(
        List<ActiveTaskHandle<T>> tasks, Map<Long, Settled> settled, long start, @Nullable Throwable failure
    ) {
        Duration commit = Duration.ofNanos(System.nanoTime() - start);
        long succeeded = 0;
        long failed = 0;
        Instant due = null;
        for (ActiveTaskHandle<T> task : tasks) {
            Decision decision = Objects.requireNonNull(task.decision);
            Settled result = settled.get(task.id());
            if (result != null && result.outcome() == 1) {
                succeeded++;
            } else if (result != null) {
                boolean queued = result.outcome() == 0 && !(decision instanceof Decision.Suspend);
                if (result.outcome() == TaskStore.DEAD || (queued && decision instanceof Decision.Retry r && r.counted())) {
                    failed++;
                }
                Instant runAt = result.runAt();
                if (queued && runAt != null && (due == null || runAt.isBefore(due))) {
                    due = runAt;
                }
            }
            if (task.run != null) {
                engine.emit(event(task, task.run, decision, result, commit, failure));
            }
        }
        if (due != null) {
            engine.housekeeper.dueAt(due);
        }
        if (worker.health != null) {
            worker.health.record(engine.now(), succeeded, failed);
        }
    }

    private static TaskEvent event(
        ActiveTaskHandle<?> task, TaskEvent.Run run, Decision decision, @Nullable Settled result, Duration commit,
        @Nullable Throwable failure
    ) {
        Duration handler = Duration.ofNanos(task.durationNanos);
        String step = task.step();
        if (result == null) {
            return new TaskEvent.LostClaim(run, handler, commit, decision, failure != null ? failure : claimLost(task));
        }
        if (result.outcome() == 2) {
            return new TaskEvent.Cancelled(run, handler, commit);
        }
        return switch (decision) {
            case Decision.Success s -> new TaskEvent.Completed(run, handler, commit, s.detail());
            case Decision.Cancelled _ -> new TaskEvent.Cancelled(run, handler, commit);
            case Decision.Filtered f -> new TaskEvent.Filtered(run, handler, commit, f.reason(), step);
            case Decision.Later l -> new TaskEvent.Later(
                run, handler, commit, Duration.of(EngineSupport.micros(l.delay()), ChronoUnit.MICROS), step);
            case Decision.Suspend s -> new TaskEvent.Suspended(run, handler, commit, s.reason(), step);
            case Decision.DeadLetter d -> new TaskEvent.DeadLettered(run, handler, commit, d.cause(), false, step);
            case Decision.Retry r -> result.outcome() == TaskStore.DEAD
                ? new TaskEvent.DeadLettered(run, handler, commit, r.cause(), true, step)
                : new TaskEvent.Retried(run, handler, commit, r.cause(), r.counted(), result.runAt(), step);
        };
    }
}
