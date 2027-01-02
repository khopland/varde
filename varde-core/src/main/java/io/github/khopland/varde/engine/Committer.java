package io.github.khopland.varde.engine;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.TaskStore.Claim;
import io.github.khopland.varde.engine.TaskStore.Committed;
import io.github.khopland.varde.engine.TaskStore.Decided;
import io.github.khopland.varde.engine.TaskStore.Settled;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PSQLState;

/** Commits what a topic's handlers decided, and claims the next tasks in the same round trip. */
final class Committer<T> {

    private static final String IN_COMMIT_HOOK = "inside a task.onCommit hook, where hooks added now never run: "
        + "write on the connection the hook is given";

    /**
     * The most round trips that run at once for slots which can share one. Two are easiest on a database next door and let
     * FIFO slots coalesce into larger batches; keyed topics keep four so higher-latency networks don't stall them.
     */
    private static final int ROUND_TRIPS = 4;
    private static final int FIFO_ROUND_TRIPS = 2;

    private static final ScopedValue<Boolean> COMMITTING = ScopedValue.newInstance();

    private final VardeEngine engine;
    private final TopicWorker<T> worker;
    private final RoundTripGate<T> gate;
    private final FifoCursor fifoCursor;
    private final KeyedCursor keyedCursor;

    Committer(VardeEngine engine, TopicWorker<T> worker) {
        this(engine, worker, new FifoCursor(), new KeyedCursor());
    }

    Committer(VardeEngine engine, TopicWorker<T> worker, FifoCursor fifoCursor, KeyedCursor keyedCursor) {
        this.engine = engine;
        this.worker = worker;
        this.gate = new RoundTripGate<>(worker.ordering == 0 ? FIFO_ROUND_TRIPS : ROUND_TRIPS);
        this.fifoCursor = fifoCursor;
        this.keyedCursor = keyedCursor;
    }

    /**
     * {@code drained} when no more tasks could start now, {@code passed} when a claim that starts over may still find some,
     * {@code gotAll} when a claim looked at the whole topic and nothing is left until someone is told of a task.
     */
    record Turn(List<ClaimedRow> claimed, boolean drained, boolean passed, boolean gotAll) {
        /** There was no claim. */
        static final Turn NONE = new Turn(List.of(), true, false, false);

        Turn(List<ClaimedRow> claimed, boolean drained, boolean passed) {
            this(claimed, drained, passed, false);
        }

        /** The part of a shared turn that one slot gets. */
        Turn part(int from, int to) {
            return new Turn(claimed.subList(from, to), drained, passed, gotAll);
        }
    }

    /** Whether this runs as part of a commit, where code of the application may still stage something. */
    static boolean isCommitting() {
        return COMMITTING.isBound() || TopicScope.stagingRefusal() != null;
    }

    /** Runs code that calls batch contexts for tasks that have ended. */
    static <R extends @Nullable Object, X extends Throwable> R committing(ScopedValue.CallableOp<R, X> code) throws X {
        return ScopedValue.where(COMMITTING, true).call(code);
    }

    /**
     * Commits {@code done} and claims up to {@code limit} tasks; either may be nothing. Slots that have to wait for a
     * round trip share the next one.
     */
    Turn turn(List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, int limit) {
        if (contexts != null || isTransactional(done)) {
            return contexts != null ? committing(() -> turnAlone(done, contexts, limit)) : turnAlone(done, null, limit);
        }
        return gate.turn(done, limit, (allDone, allLimit) -> turnAlone(allDone, null, allLimit));
    }

    private boolean isTransactional(List<ActiveTaskHandle<T>> done) {
        return engine.testHooks.mayLoseCommits()
            || done.stream().anyMatch(t -> t.decision instanceof Decision.Success && t.needsTransaction());
    }

    private Turn turnAlone(List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, int limit) {
        Turn turn = done.isEmpty() ? null : commit(done, contexts, limit);
        while (turn == null || (!turn.drained && turn.claimed.isEmpty())) {
            if (limit == 0 || !worker.mayClaim()) {
                return Turn.NONE;
            }
            Claim claim = claim(limit);
            try {
                turn = turn(claim, engine.tx.retrying(true, () -> !worker.mayClaim(),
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
            .map(row -> new Decided(row.claim(), -5, null, 0L)).toList();
        engine.afterSettled(engine.tx.auto(conn -> engine.tasks.commit(conn, decisions, null, true)).settled().values());
    }

    /** A task that waits for a signal may have got it already. */
    static boolean mayBeReadyAgain(@Nullable Decision decision) {
        return decision instanceof Decision.WaitFor || Duration.ZERO.equals(decision instanceof Decision.Retry r ? r.retryAfter()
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
        Claim claim = new Claim(worker.topicId, ordering, worker.laneBlocking, engine.lease.id, limit,
            ordering == 0 ? Long.toString(fifoCursor.next()) : "");
        return ordering == 0 ? claim : keyedCursor.next(claim);
    }

    /** Tasks were put back on the queue, perhaps ahead of those that this node claimed last. */
    void startOver() {
        fifoCursor.startOver();
    }

    /** After which task a poll of this topic is to look. */
    long startPoll() {
        return worker.ordering == 0 ? fifoCursor.next() : keyedCursor.startPoll();
    }

    void polled(long after, boolean found) {
        if (worker.ordering != 0) {
            keyedCursor.polled(after, found);
        } else if (!fifoCursor.claimed(after, List.of(), 1) && found) {
            startOver(); // it may be a task that the next claim would go by
        }
    }

    /** How long a slot waits, when its claim left tasks out, before it looks for them. */
    long nanosUntilStartOver() {
        return Math.max(FifoCursor.START_OVER_NANOS, worker.ordering == 0 ? 0 : keyedCursor.nanosUntilAll());
    }

    private Turn turn(Claim claim, Committed committed) {
        List<ClaimedRow> claimed = committed.claimed();
        boolean full = claimed.size() == claim.limit();
        if (claim.ordering() == 0) {
            boolean passed = fifoCursor.claimed(Long.parseLong(claim.cursor()), claimed, claim.limit());
            return new Turn(claimed, !full, passed, !full && !passed);
        }
        // Never all: when a task ends, the next one of its key becomes ready, and nobody is told
        boolean passed = keyedCursor.claimed(claim, committed);
        return new Turn(claimed, !full && committed.wrapped() && claim.cursor().isEmpty(), passed);
    }

    /** Another node took one of the keys first; the unique index let only one of us have it. */
    private static boolean lostRace(Throwable e) {
        return EngineSupport.hasSqlState(e, PSQLState.UNIQUE_VIOLATION.getState());
    }

    /** Commits the decisions, and claims in the same round trip if it can; returns null if it did not claim. */
    private @Nullable Turn commit(List<ActiveTaskHandle<T>> done, @Nullable TaskContexts<T> contexts, int limit) {
        if (done.stream().anyMatch(task -> mayBeReadyAgain(task.decision))) {
            startOver();
        }
        long start = System.nanoTime();
        try {
            List<CommitHook> hooks = contextHooks(contexts, done);
            // Hooks should not run under the plan settings and locks of a claim
            if (limit > 0 && hooks.isEmpty() && !isTransactional(done)) {
                Claim claim = claim(limit);
                try {
                    return turn(claim, commitOnce(done, contexts, hooks, claim));
                } catch (Throwable e) {
                    EngineSupport.rethrowFatal(e);
                    if (!lostRace(e)) {
                        engine.lease.suspectLost = true;
                    }
                    VardeEngine.log.debug("Commit with a claim failed on topic {}, trying without: {}", worker.topic, e.getMessage());
                }
            }
            commitOnce(done, contexts, hooks, null);
        } catch (Throwable e) {
            EngineSupport.rethrowFatal(e);
            if (done.size() == 1 || !engine.mayCommit()) {
                notCommitted(done, start, e);
                return null;
            }
            VardeEngine.log.warn("Batch commit failed on topic {} ({}); committing its {} tasks one by one",
                worker.topic, (e instanceof OwnFailure own ? own.cause() : e).toString(), done.size());
            for (ActiveTaskHandle<T> task : done) {
                List<ActiveTaskHandle<T>> one = List.of(task);
                long taskStart = System.nanoTime();
                try {
                    try {
                        commitOnce(one, contexts, contextHooks(contexts, one), null);
                    } catch (Throwable failure) {
                        notCommitted(one, taskStart, failure);
                    }
                } catch (Throwable failure) {
                    EngineSupport.rethrowFatal(failure);
                    VardeEngine.log.warn("Failed to commit task {} on topic {}: {}", task.id(), worker.topic, failure.toString());
                }
            }
        }
        return null;
    }

    /** What a task does in its commit failed, and nothing of it was committed. That counts as if its handler had thrown. */
    private static final class OwnFailure extends VardeException {
        private static final long serialVersionUID = 1L;

        private OwnFailure(Throwable cause) {
            super("A commit hook or follow-up push failed: " + cause, cause);
        }

        static OwnFailure of(Throwable t) {
            EngineSupport.rethrowFatal(t); // a hook of the application may throw anything else
            return new OwnFailure(t);
        }

        Throwable cause() {
            return Objects.requireNonNull(getCause());
        }
    }

    /** Commits a task as failed if that is its own doing. Otherwise throws, and the database still has it running here. */
    private void notCommitted(List<ActiveTaskHandle<T>> tasks, long start, Throwable failure) {
        Throwable cause = failure;
        if (failure instanceof OwnFailure own && tasks.size() == 1 && engine.mayCommit()) {
            ActiveTaskHandle<T> task = tasks.getFirst();
            task.decision = worker.failure(task, task.deadline, own.cause());
            try {
                commitOnce(tasks, null, List.of(), null);
                return;
            } catch (RuntimeException e) {
                e.addSuppressed(own);
                cause = e;
            }
        }
        lost(tasks, start, cause);
        if (cause instanceof Error e) {
            throw e;
        }
        throw cause instanceof RuntimeException e ? e : new VardeException(cause.toString(), cause);
    }

    private List<CommitHook> contextHooks(@Nullable TaskContexts<T> contexts, List<ActiveTaskHandle<T>> done) {
        try {
            return contexts != null ? contexts.commitHooks(succeeded(done)) : List.of();
        } catch (Throwable t) {
            throw OwnFailure.of(t);
        }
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
        List<Decided> decisions = done.stream().map(task -> decide(task, Objects.requireNonNull(task.decision))).toList();
        List<PushPath.Pushed> pushed = new ArrayList<>();
        Committed committed;
        boolean[] written = new boolean[1];
        List<Consumer<Boolean>> completions = new ArrayList<>(0);
        boolean ended = false;
        try {
            // The handler is done, so wait for a database that is gone. With a claim, the caller tries again without it first
            Duration outage = claim == null ? engine.config.nodeLease() : Duration.ZERO;
            committed = engine.tx.retrying(!transactional, () -> {
                written[0] = false; // here, since an attempt may not even get a connection
                ended(completions, false);
                return !engine.mayCommit();
            }, outage, conn -> {
                Committed result = engine.tasks.commit(conn, decisions, claim, worker.synchronousCommit);
                if (transactional) {
                    checkClaims(succeeded, contextHooks, result);
                    pushed.clear();
                    try {
                        runHooks(conn, succeeded, contextHooks, completions);
                        pushed.addAll(pushStaged(conn, succeeded));
                    } catch (Throwable t) {
                        throw OwnFailure.of(t);
                    }
                    engine.testHooks.maybeLoseCommit(worker.topic, done);
                    written[0] = true;
                }
                return result;
            });
            ended = true;
        } catch (VardeException e) {
            // What the hooks wrote may break a constraint that Postgres only checks at the end
            throw written[0] && TransientSql.isRefused(e.getCause()) ? OwnFailure.of(Objects.requireNonNull(e.getCause())) : e;
        } catch (EngineTestHooks.LostCommit e) {
            if (e.kind == 0) {
                throw e;
            }
            committed = engine.tx.auto(conn -> engine.tasks.commit(conn, done.stream().map(t -> new Decided(t.row.claim(), e.kind,
                "The test kit simulated a crash before the commit", 0L)).toList(), null, true));
            report(done, Map.of(), start, new VardeException("Completion transaction rolled back"));
            return committed;
        } finally {
            if (!ended) {
                ended(completions, false);
            }
        }
        Map<Long, Settled> settled = committed.settled();
        succeeded.forEach(task -> task.closeStaged(null));
        pushed.forEach(engine.pushes::announce);
        ended(completions, true);
        engine.followUp(settled.values());
        report(done, settled, start, null);
        if (contexts != null) {
            contexts.afterCommit(succeeded.stream().filter(task -> settled.containsKey(task.id())).toList());
        }
        return committed;
    }

    private static Decided decide(ActiveTaskHandle<?> task, Decision decision) {
        int kind;
        String detail = null;
        String trace = null;
        String signature = null;
        Long delay = null;
        switch (decision) {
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
                trace = StoredTrace.of(d.cause());
                signature = StoredTrace.signature(d.cause());
            }
            case Decision.Retry r -> {
                kind = r.counted() ? 0 : -1;
                detail = EngineSupport.formatError(task.step(), r.cause());
                trace = StoredTrace.of(r.cause());
                signature = StoredTrace.signature(r.cause());
                delay = r.retryAfter() != null ? EngineSupport.micros(r.retryAfter()) : null;
            }
            case Decision.Later l -> {
                kind = -2;
                delay = EngineSupport.micros(l.delay());
            }
            case Decision.WaitFor w -> {
                kind = -6;
                detail = w.signal().name();
                trace = Signals.seen(task, w.signal());
                delay = Math.max(1L, EngineSupport.micros(w.timeout()));
            }
            case Decision.Suspend s -> {
                kind = -3;
                detail = s.reason();
                delay = 0L;
            }
        }
        return new Decided(task.row.claim(), (short) kind, detail != null ? EngineSupport.formatText(detail) : null,
            trace, signature, delay, kind == 1 && task.row.lean());
    }

    /** Throws for a task that is no longer ours, so that the others commit one by one without this one's writes. */
    private void checkClaims(List<ActiveTaskHandle<T>> succeeded, List<CommitHook> contextHooks, Committed result) {
        for (ActiveTaskHandle<T> task : succeeded) {
            if ((task.needsTransaction() || !contextHooks.isEmpty()) && !result.settled().containsKey(task.id())) {
                throw claimLost(task);
            }
        }
    }

    private void runHooks(
        Connection conn, List<ActiveTaskHandle<T>> succeeded, List<CommitHook> contextHooks, List<Consumer<Boolean>> completions
    ) throws SQLException {
        TopicScope.<@Nullable Void, SQLException>callWithCompletions(completions, () -> {
            runHooks(SchemaJdbc.unwrap(conn), succeeded, contextHooks);
            return null;
        });
    }

    private void runHooks(
        Connection hookConnection, List<ActiveTaskHandle<T>> succeeded, List<CommitHook> contextHooks
    ) throws SQLException {
        for (ActiveTaskHandle<T> task : succeeded) {
            task.beginCommit();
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

    /** Tells what the hooks left behind how their transaction ended, once. */
    private void ended(List<Consumer<Boolean>> completions, boolean committed) {
        List<Consumer<Boolean>> actions = List.copyOf(completions);
        completions.clear();
        for (Consumer<Boolean> action : actions) {
            try {
                action.accept(committed);
            } catch (Throwable t) {
                EngineSupport.rethrowFatal(t);
                VardeEngine.log.warn("What a commit hook on topic {} wanted to do after its transaction failed", worker.topic, t);
            }
        }
    }

    private List<PushPath.Pushed> pushStaged(Connection conn, List<ActiveTaskHandle<T>> succeeded) throws SQLException {
        Map<String, PushPath.Prepared> byTopic = new LinkedHashMap<>();
        for (ActiveTaskHandle<T> task : succeeded) {
            for (TaskStaging.Staged staged : task.staged()) {
                byTopic.merge(staged.push().topic(), staged.push(), PushPath.Prepared::and);
            }
        }
        List<PushPath.Pushed> pushed = new ArrayList<>();
        List<Long> readyBatches = new ArrayList<>();
        for (PushPath.Prepared push : byTopic.values()) {
            pushed.add(engine.pushes.write(conn, push, true, readyBatches));
        }
        if (!readyBatches.isEmpty()) { // not before now, since a push to a later topic may have joined one
            pushed.addLast(pushed.removeLast().waking(engine.batchStore.complete(conn, readyBatches).topics()));
        }
        return pushed;
    }

    /** Saves how far a running task has come, and writes what it has staged so far. */
    void saveCursor(ActiveTaskHandle<T> task, String cursor) {
        CallerTx caller = new CallerTx(engine, null);
        Optional<TransactionBinding.ActiveTransaction> bound = caller.bound();
        List<Consumer<Boolean>> completions = new ArrayList<>(0);
        boolean[] written = new boolean[1];
        EngineTx.Work<List<PushPath.Pushed>> work = conn -> {
            checkHeld(task, true);
            checkHeld(task, engine.tasks.saveCursor(conn, task.row.claim(), cursor, bound.isPresent() || worker.synchronousCommit));
            List<ActiveTaskHandle<T>> one = List.of(task);
            runHooks(conn, one, List.of(), completions);
            List<PushPath.Pushed> pushed = pushStaged(conn, one);
            written[0] = true;
            return pushed;
        };
        try {
            if (bound.isPresent()) {
                join(caller, task, work);
                afterCompletion(task, bound.get(), completions);
            } else {
                List<PushPath.Pushed> pushed = engine.tx.retrying(false, () -> {
                    written[0] = false;
                    ended(completions, false);
                    return !engine.mayCommit();
                }, work);
                task.close(task.takeWritten());
                pushed.forEach(engine.pushes::announce);
                ended(completions, true);
            }
        } catch (Throwable t) {
            if (bound.isEmpty() && written[0] && task.needsTransaction() && !TransientSql.isRefused(t.getCause())) {
                task.staging.mayBeWritten(); // Postgres got the COMMIT, or not
            }
            task.notWritten();
            ended(completions, false);
            throw t;
        }
    }

    /** Finishes a task, with what it has staged, in the transaction that its handler has open. */
    void complete(ActiveTaskHandle<T> task) {
        CallerTx caller = new CallerTx(engine, null);
        TransactionBinding.ActiveTransaction bound = caller.bound().orElseThrow(() -> new IllegalStateException(
            "task.complete() finishes the task in the transaction that the handler has open, and there is none that Varde knows of. "
                + "Call it inside a @Transactional method, or return Decision.success() instead"));
        if (worker.hasContexts()) {
            throw new IllegalStateException("task.complete() can't be called on topic '" + worker.topic
                + "': it has a ClaimContext, so all tasks of a claim commit together. Return Decision.success() instead");
        }
        long start = System.nanoTime();
        List<ActiveTaskHandle<T>> one = List.of(task);
        List<Consumer<Boolean>> completions = new ArrayList<>(0);
        Settled[] settled = new Settled[1];
        try {
            join(caller, task, conn -> {
                checkHeld(task, true);
                Settled result = engine.tasks.commit(conn, List.of(decide(task, Decision.success())), null, true).settled().get(task.id());
                checkHeld(task, result != null);
                settled[0] = Objects.requireNonNull(result);
                runHooks(conn, one, List.of(), completions);
                List<PushPath.Pushed> pushed = pushStaged(conn, one);
                engine.testHooks.maybeLoseCommit(worker.topic, one);
                return pushed;
            });
        } catch (Throwable t) {
            task.notWritten();
            ended(completions, false);
            throw t;
        }
        task.staging.completing(new TaskStaging.Completion(settled[0], System.nanoTime() - start));
        bound.afterCompletion(task.staging::completed);
        afterCompletion(task, bound, completions);
    }

    /** Writes in the caller's transaction, all or nothing: the caller may catch what a hook throws, and commit. */
    private void join(CallerTx caller, ActiveTaskHandle<T> task, EngineTx.Work<List<PushPath.Pushed>> work) {
        caller.run(false, (conn, afterCommit) -> {
            Savepoint before = task.needsTransaction() ? conn.setSavepoint() : null;
            List<PushPath.Pushed> pushed;
            try {
                pushed = work.run(conn);
            } catch (Throwable t) {
                if (before != null) {
                    try {
                        conn.rollback(before);
                    } catch (SQLException e) {
                        t.addSuppressed(e); // the connection is gone, and the transaction with it
                    }
                }
                throw t;
            }
            afterCommit.accept(() -> pushed.forEach(engine.pushes::announce));
            return pushed;
        });
    }

    /** What a task had staged is written in the caller's transaction, and waits again if that is undone. */
    private void afterCompletion(
        ActiveTaskHandle<T> task, TransactionBinding.ActiveTransaction bound, List<Consumer<Boolean>> completions
    ) {
        TaskStaging.Written written = task.takeWritten();
        bound.afterCompletion(committed -> {
            if (committed) {
                task.close(written);
            } else {
                if (bound.isOutcomeUnknown() && !(written.hooks().isEmpty() && written.staged().isEmpty())) {
                    task.staging.mayBeWritten();
                }
                task.putBack(written);
            }
            ended(completions, committed);
        });
    }

    /** Leaves out the tasks that their handlers have finished, and tells the observers of them. */
    List<ActiveTaskHandle<T>> withoutCompleted(List<ActiveTaskHandle<T>> done) {
        if (done.stream().allMatch(task -> task.completion() == null)) {
            return done;
        }
        List<ActiveTaskHandle<T>> open = new ArrayList<>(done.size());
        for (ActiveTaskHandle<T> task : done) {
            TaskStaging.Completion completion = task.completion();
            if (completion == null) {
                open.add(task);
                continue;
            }
            engine.followUp(List.of(completion.settled()));
            report(List.of(task), Map.of(task.id(), completion.settled()), System.nanoTime() - completion.nanos(), null);
        }
        return open;
    }

    /** Saves what a step gave, merging committed results + this step in Postgres so concurrent transactions stay isolated. */
    void saveOnce(ActiveTaskHandle<T> task, OnceResults results, String step, String result) {
        String toPersist = results.committedWith(step, result);
        EngineTx.Work<Boolean> work = conn -> {
            checkHeld(task, true);
            checkHeld(task, engine.tasks.saveOnce(conn, task.row.claim(), toPersist));
            return true;
        };
        CallerTx caller = new CallerTx(engine, null);
        Optional<TransactionBinding.ActiveTransaction> bound = caller.bound();
        if (bound.isPresent()) {
            caller.run(true, (conn, _) -> work.run(conn));
            OnceResults.Pending token = results.putPending(step, result);
            bound.get().afterCompletion(committed -> results.finishPending(step, token, committed));
        } else {
            // The step has run, so wait for a database that is gone
            engine.tx.retrying(true, () -> !engine.mayCommit(), engine.config.nodeLease(), work);
            results.put(step, result);
        }
    }

    /**
     * For what a handler saves while it runs, before the write and after it. After a failover, a later attempt on this node may
     * have a claim that is equal to this one's, and then the write finds that.
     */
    private static void checkHeld(ActiveTaskHandle<?> task, boolean found) {
        if (!found || task.replaced) {
            throw claimLost(task);
        }
    }

    private static VardeException claimLost(ActiveTaskHandle<?> task) {
        return new VardeException("Claim fenced: task " + task.id() + " is no longer owned by this node");
    }

    /** Gives up on tasks that finished after this node had lost its lease. */
    void abandon(List<ActiveTaskHandle<T>> done) {
        lost(done, System.nanoTime(), new VardeException("This node lost its lease before it could commit the task"));
    }

    private void lost(List<ActiveTaskHandle<T>> tasks, long start, Throwable cause) {
        report(tasks, Map.of(), start, cause);
    }

    /** Tells the housekeeper about retries, and observers about every task. */
    private void report(
        List<ActiveTaskHandle<T>> tasks, Map<Long, Settled> settled, long start, @Nullable Throwable failure
    ) {
        Duration commit = Duration.ofNanos(System.nanoTime() - start);
        Instant due = null;
        for (ActiveTaskHandle<T> task : tasks) {
            Decision decision = Objects.requireNonNull(task.decision);
            Settled result = settled.get(task.id());
            if (result != null && result.outcome() != 1) {
                engine.failures.settled(task, decision, result, worker.options.retryPolicy());
                boolean queued = result.outcome() == 0 && !(decision instanceof Decision.Suspend);
                Instant runAt = result.runAt();
                if (queued && runAt != null && (due == null || runAt.isBefore(due))) {
                    due = runAt;
                }
            } else if (result == null) {
                task.lost = true; // the queue may have an earlier claim of this node, after a failover
            }
            if (task.run != null) {
                engine.emit(event(task, task.run, decision, result, commit, failure));
            }
        }
        if (due != null) {
            engine.housekeeper.dueAt(due);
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
            case Decision.WaitFor w -> new TaskEvent.Waiting(run, handler, commit, w.signal().name(), result.runAt(), step);
            case Decision.Suspend s -> new TaskEvent.Suspended(run, handler, commit, s.reason(), step);
            case Decision.DeadLetter d -> new TaskEvent.DeadLettered(run, handler, commit, d.cause(), false, step);
            case Decision.Retry r -> result.outcome() == TaskStore.DEAD
                ? new TaskEvent.DeadLettered(run, handler, commit, r.cause(), true, step)
                : new TaskEvent.Retried(run, handler, commit, r.cause(), r.counted(), result.runAt(), step);
        };
    }
}
