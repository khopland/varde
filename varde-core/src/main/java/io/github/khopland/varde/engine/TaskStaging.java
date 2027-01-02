package io.github.khopland.varde.engine;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/** Staging of commit hooks and follow-up pushes, plus cursor and {@code once} checkpoints for an active task. */
final class TaskStaging<T> {

    /** A push that waits for the task's success, with the observer scope to close then. */
    record Staged(PushPath.Prepared push, VardeObserver.PushScope scope) {}

    /** What was staged, which a saved cursor has written: first what the handler did, then what the hooks did. */
    record Written(List<CommitHook> hooks, List<Staged> staged, int stagedByHandler) {
        boolean isEmpty() {
            return hooks.isEmpty() && staged.isEmpty();
        }
    }

    /** What {@code task.complete()} did, in a transaction that has committed. */
    record Completion(TaskStore.Settled settled, long nanos) {}

    private enum Completing {
        NO,
        /** The handler's transaction has it, and has not ended. */
        WRITTEN,
        COMMITTED,
        ROLLED_BACK,
        /** The test kit simulates that the node died before the commit. */
        LOST
    }

    private static final String MAY_BE_WRITTEN = "The connection broke before Postgres said whether an earlier task.saveCursor was"
        + " committed. What the task had staged would be done twice if this attempt saved it again";
    private static final String COMPLETED = "after task.complete(), which has to come last";

    private final VardeEngine engine;
    private final ActiveTaskHandle<T> task;
    /** Held while a cursor or {@code task.complete()} is saved. What other threads stage meanwhile has to wait. */
    private final ReentrantLock saving = new ReentrantLock();

    // guarded by this
    private final List<CommitHook> hooks = new ArrayList<>(0);
    private final List<Staged> staged = new ArrayList<>(0);
    private int stagedByHandler = -1;
    private boolean saves;
    /** How many transactions that have not ended have written something, which they put back if they roll back. */
    private int unended;
    /** The save has begun to read what waits. What the end of another transaction puts back from then on is in {@link #later}. */
    private boolean reads;
    private final List<Written> later = new ArrayList<>(0);
    private @Nullable OnceResults once;
    /** A cursor was saved with what was staged, or not: nobody knows. */
    private boolean mayBeWritten;
    private Completing completing = Completing.NO;
    private @Nullable Completion completion;

    TaskStaging(VardeEngine engine, ActiveTaskHandle<T> task) {
        this.engine = engine;
        this.task = task;
    }

    synchronized List<CommitHook> hooks() {
        return List.copyOf(hooks);
    }

    synchronized List<Staged> staged() {
        return List.copyOf(staged);
    }

    synchronized boolean needsTransaction() {
        return !hooks.isEmpty() || !staged.isEmpty();
    }

    /**
     * Whether a save may have hooks to run or something to push: what is staged now, and what the transaction of another thread
     * puts back while this save waits for the task's row.
     */
    synchronized boolean mayHaveToWrite() {
        return needsTransaction() || unended > 0;
    }

    /** Before each attempt to commit: drops what commit hooks staged in an attempt that rolled back. */
    void beginCommit() {
        List<Staged> dropped;
        synchronized (this) {
            reads = saves;
            if (stagedByHandler < 0) {
                stagedByHandler = staged.size();
            }
            List<Staged> tail = staged.subList(stagedByHandler, staged.size());
            dropped = List.copyOf(tail);
            tail.clear();
        }
        dropped.forEach(s -> engine.pushes.close(s.scope, new VardeException("Staged push rolled back")));
    }

    /** After a cursor was saved: what was staged so far must not be written again. */
    synchronized Written takeWritten() {
        Written written = new Written(List.copyOf(hooks), List.copyOf(staged), stagedByHandler < 0 ? staged.size() : stagedByHandler);
        hooks.clear();
        staged.clear();
        stagedByHandler = -1;
        unended += written.isEmpty() ? 0 : 1;
        return written;
    }

    /** After a cursor could not be saved: everything still waits, but for what the hooks staged. */
    void notWritten() {
        beginCommit();
        synchronized (this) {
            stagedByHandler = -1;
        }
    }

    /** This attempt can write nothing more of what it has staged. The next one starts from the cursor that the database has. */
    synchronized void mayBeWritten() {
        mayBeWritten = true;
    }

    private synchronized void checkNotWritten() {
        if (mayBeWritten) {
            throw new VardeException(MAY_BE_WRITTEN);
        }
    }

    /** What the transaction that the cursor was saved in did is undone. The hooks run again, and stage theirs anew. */
    void putBack(Written written) {
        synchronized (this) {
            unended -= written.isEmpty() ? 0 : 1;
            if (reads) {
                later.add(written);
            } else {
                stageAgain(written);
            }
        }
        written.staged.subList(written.stagedByHandler, written.staged.size())
            .forEach(s -> engine.pushes.close(s.scope, new VardeException("Staged push rolled back")));
    }

    private synchronized void stageAgain(Written written) {
        hooks.addAll(0, written.hooks);
        staged.addAll(0, written.staged.subList(0, written.stagedByHandler));
    }

    /** Runs {@code save}, which then takes all that waits for written, or none of it. */
    private void saving(Runnable save) {
        synchronized (this) {
            saves = true;
        }
        try {
            save.run();
        } finally {
            synchronized (this) {
                saves = false;
                reads = false;
                later.forEach(this::stageAgain);
                later.clear();
            }
        }
    }

    void close(Written written) {
        synchronized (this) {
            unended -= written.isEmpty() ? 0 : 1;
        }
        written.staged.forEach(s -> engine.pushes.close(s.scope, null));
    }

    /** Closes the scopes of the staged pushes, once. */
    void closeStaged(@Nullable Throwable error) {
        List<Staged> open;
        synchronized (this) {
            open = List.copyOf(staged);
            staged.clear();
        }
        open.forEach(s -> engine.pushes.close(s.scope, error));
    }

    void saveCursor(String cursor) {
        if (Objects.requireNonNull(cursor, "cursor").indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Postgres can't store the character 0 in a cursor");
        }
        checkMaySave("saveCursor");
        saving.lock();
        try {
            EngineTestHooks.reached("before saveCursor(\"%s\")", cursor);
            checkNotWritten();
            saving(() -> Objects.requireNonNull(task.committer, "committer").saveCursor(task, cursor));
            EngineTestHooks.reached("after saveCursor(\"%s\")", cursor);
        } finally {
            saving.unlock();
        }
    }

    @SuppressWarnings("NullAway") // null is what the action gave, so R allows it
    <R extends @Nullable Object, X extends Throwable> R once(
        String step, TypeRef<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        Objects.requireNonNull(action, "action");
        if (Objects.requireNonNull(step, "step").isBlank() || step.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("The name of a step must not be blank or have the character 0");
        }
        checkMaySave("once");
        PayloadCodec<R> codec = engine.pushes.codec(task.topic(), type);
        OnceResults results = onceResults();
        String earlier = results.begin(step);
        if (earlier != null) {
            return OnceResults.decode(step, codec, earlier);
        }
        try {
            EngineTestHooks.reached("before the action of once(\"%s\")", step);
            R result = action.call();
            String encoded = OnceResults.encode(codec, result);
            checkMaySave("once");
            EngineTestHooks.reached("after the action of once(\"%s\"), before its result was saved", step);
            Objects.requireNonNull(task.committer, "committer").saveOnce(task, results, step, encoded);
            EngineTestHooks.reached("after the result of once(\"%s\") was saved", step);
            return result;
        } finally {
            results.end(step);
        }
    }

    void complete() {
        checkMaySave("complete");
        saving.lock();
        try {
            checkMaySave("complete");
            checkNotWritten();
            EngineTestHooks.reached("before %s", "task.complete()");
            saving(() -> Objects.requireNonNull(task.committer, "committer").complete(task));
            EngineTestHooks.reached("after %s", "task.complete()");
        } catch (EngineTestHooks.LostCommit e) {
            synchronized (this) {
                completing = Completing.LOST;
            }
            throw e;
        } finally {
            saving.unlock();
        }
    }

    /** The handler's transaction now finishes the task if it commits. */
    synchronized void completing(Completion done) {
        completing = Completing.WRITTEN;
        completion = done;
    }

    synchronized void completed(boolean committed) {
        completing = committed ? Completing.COMMITTED : Completing.ROLLED_BACK;
    }

    /** Null unless the handler has finished the task itself. */
    synchronized @Nullable Completion completion() {
        return completing == Completing.COMMITTED ? completion : null;
    }

    /** What the attempt came to, whose handler gave {@code decision}. */
    synchronized Decision ended(Decision decision) {
        return switch (completing) {
            case NO -> mayBeWritten && decision instanceof Decision.Success
                ? Decision.retry(new VardeException(MAY_BE_WRITTEN)) : decision;
            case COMMITTED -> {
                if (!hooks.isEmpty() || !staged.isEmpty()) {
                    VardeEngine.log.warn("Task {} on topic {} is done without {} of its commit hooks and {} of its follow-up pushes: the"
                        + " transaction that had saved them rolled back while another thread called task.complete(). Wait for the"
                        + " threads of a handler before that", task.id(), task.topic(), hooks.size(), staged.size());
                }
                if (!(decision instanceof Decision.Success)) {
                    VardeEngine.log.warn("The handler of task {} on topic {} had finished it with task.complete(), so what came "
                        + "afterwards does not count: {}", task.id(), task.topic(), decision,
                        decision instanceof Decision.Retry r ? r.cause() : decision instanceof Decision.DeadLetter d ? d.cause() : null);
                }
                yield Decision.success();
            }
            // Success would lose what the handler wrote
            case WRITTEN, ROLLED_BACK -> decision instanceof Decision.Success ? Decision.retry(new VardeException(
                "The transaction in which the handler called task.complete() did not commit, or went back to a savepoint, so the task"
                    + " is not done")) : decision;
            case LOST -> Decision.retryUncounted(Duration.ZERO, new VardeException("The test kit simulated a crash before the commit"));
        };
    }

    void onCommit(CommitHook hook) {
        Objects.requireNonNull(hook, "hook");
        String refusal = TopicScope.stagingRefusal();
        if (refusal != null) {
            throw new IllegalStateException("task.onCommit can't be called " + refusal);
        }
        // It runs once the handler is done, whose MDC and span are gone from the thread by then
        TopicScope.Context context = TopicScope.capture();
        stage("onCommit", () -> hooks.add(conn -> context.<@Nullable Void, SQLException>call(() -> {
            hook.onCommit(conn);
            return null;
        })));
    }

    <C> void pushAll(List<TaskDraft<C>> drafts) {
        if (Objects.requireNonNull(drafts, "drafts").isEmpty()) {
            return;
        }
        ClaimedRow row = task.row;
        PushContext origin = new PushContext(row.taskId(), row.rootId() != null ? row.rootId() : row.taskId());
        List<TaskDraft<C>> intercepted = engine.pushes.intercept(List.copyOf(drafts), origin, row.headers());
        VardeObserver.PushScope scope = engine.pushes.openScope(intercepted.getFirst().topicName());
        scope.detachScope();
        try {
            PushPath.Prepared push = engine.pushes.prepare(intercepted, origin, row.batchId(), scope.systemMeta());
            stage("push", () -> staged.add(new Staged(push, scope)));
        } catch (Throwable t) {
            engine.pushes.close(scope, t);
            throw t;
        }
    }

    private void checkMaySave(String method) {
        // The transaction that runs the hook has locked the task, and would wait for this one
        String refusal = TopicScope.stagingRefusal();
        if (refusal == null) {
            refusal = task.decision != null ? "after the attempt has ended" : isCompleting() ? COMPLETED : null;
        }
        if (refusal != null) {
            throw new IllegalStateException("task." + method + " can't be called " + refusal);
        }
    }

    private synchronized boolean isCompleting() {
        return completing == Completing.WRITTEN || completing == Completing.COMMITTED;
    }

    private synchronized OnceResults onceResults() {
        if (once == null) {
            once = new OnceResults(task.row.systemMeta().get(OnceResults.KEY));
        }
        return once;
    }

    /**
     * Adds to what commits with the task. A thread that the handler has left behind can't: nobody may commit it any more. What
     * runs on behalf of the commit itself can.
     */
    private void stage(String method, Runnable add) {
        // A hook is part of the save that has the lock, and so are the threads that it waits for
        boolean waits = TopicScope.stagingRefusal() == null;
        if (waits) {
            saving.lock();
        }
        try {
            synchronized (this) {
                if (task.decision != null && !Committer.isCommitting()) {
                    throw new IllegalStateException("task." + method + " can't be called after the attempt has ended: wait for"
                        + " the threads of a handler before it returns");
                }
                if (waits && isCompleting()) {
                    throw new IllegalStateException("task." + method + " can't be called " + COMPLETED);
                }
                add.run();
            }
        } finally {
            if (waits) {
                saving.unlock();
            }
        }
    }
}
