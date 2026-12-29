package io.github.khopland.varde.engine;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/** Staging of commit hooks and follow-up pushes, plus cursor and {@code once} checkpoints for an active task. */
final class TaskStaging<T> {

    /** A push that waits for the task's success, with the observer scope to close then. */
    record Staged(PushPath.Prepared push, VardeObserver.PushScope scope) {}

    /** What a handler staged, which a saved cursor has written. */
    record Written(List<CommitHook> hooks, List<Staged> staged) {}

    private final VardeEngine engine;
    private final ActiveTaskHandle<T> task;
    /** Held while a cursor or the result of a step is saved. What other threads stage meanwhile has to wait. */
    private final ReentrantLock saving = new ReentrantLock();

    // guarded by this
    private final List<CommitHook> hooks = new ArrayList<>(0);
    private final List<Staged> staged = new ArrayList<>(0);
    private int stagedByHandler = -1;
    private @Nullable OnceResults once;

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

    /** Before each attempt to commit: drops what commit hooks staged in an attempt that rolled back. */
    void beginCommit() {
        List<Staged> dropped;
        synchronized (this) {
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
        Written written = new Written(List.copyOf(hooks), List.copyOf(staged));
        hooks.clear();
        staged.clear();
        stagedByHandler = -1;
        return written;
    }

    /** After a cursor could not be saved: everything still waits, but for what the hooks staged. */
    void notWritten() {
        beginCommit();
        synchronized (this) {
            stagedByHandler = -1;
        }
    }

    /** The transaction that the cursor was saved in rolled back. */
    synchronized void putBack(Written written) {
        hooks.addAll(0, written.hooks);
        staged.addAll(0, written.staged);
    }

    void close(Written written) {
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
            Objects.requireNonNull(task.committer, "committer").saveCursor(task, cursor);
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
            saving.lock();
            try {
                checkMaySave("once");
                EngineTestHooks.reached("after the action of once(\"%s\"), before its result was saved", step);
                Objects.requireNonNull(task.committer, "committer").saveOnce(task, results, step, encoded);
                EngineTestHooks.reached("after the result of once(\"%s\") was saved", step);
            } finally {
                saving.unlock();
            }
            return result;
        } finally {
            results.end(step);
        }
    }

    void onCommit(CommitHook hook) {
        Objects.requireNonNull(hook, "hook");
        String refusal = TopicScope.stagingRefusal();
        if (refusal != null) {
            throw new IllegalStateException("task.onCommit can't be called " + refusal);
        }
        stage("onCommit", () -> hooks.add(hook));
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
        if (refusal != null || task.decision != null) {
            throw new IllegalStateException(
                "task." + method + " can't be called " + (refusal != null ? refusal : "after the attempt has ended"));
        }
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
                add.run();
            }
        } finally {
            if (waits) {
                saving.unlock();
            }
        }
    }
}
