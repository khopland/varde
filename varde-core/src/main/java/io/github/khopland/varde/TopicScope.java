package io.github.khopland.varde;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Thread-scoped binding of the currently executing {@link Task} (and its owning {@link Varde}
 * engine when executed by Varde), backed by Java 25 {@link ScopedValue}.
 *
 * <p>The Varde engine binds this scope automatically around every {@link TaskHandler} invocation
 * and every {@link CommitHook} execution. When bound, calls to {@link Topic} push methods on the
 * same {@link Varde} instance automatically stage downstream tasks on the current task so they
 * commit atomically with the current task and record {@code parentId}/{@code rootId} lineage.
 * Pushes through a {@link Topic} belonging to a different {@link Varde} instance execute directly
 * against that instance instead of silently staging onto the current task.
 *
 * <p>Custom {@link BatchHandler} implementations that iterate over tasks individually may bind
 * this scope explicitly with {@link #run(Task, ScopedAction)} or {@link #call(Task, ScopedValue.CallableOp)}.
 * In thread-hopping contexts (such as Kotlin coroutines), callers can bypass thread-bound scoping
 * altogether using {@link Topic#from(Task)}.
 */
public final class TopicScope {

    private static final ScopedValue<Task<?>> CURRENT = ScopedValue.newInstance();
    private static final ScopedValue<Varde> CURRENT_OWNER = ScopedValue.newInstance();
    private static final ScopedValue<String> STAGING_REFUSAL = ScopedValue.newInstance();

    private TopicScope() {}

    /**
     * Void-returning action that may throw a checked exception, used with {@link #run(Task, ScopedAction)}.
     *
     * @param <X> exception type
     */
    @FunctionalInterface
    public interface ScopedAction<X extends Throwable> {
        void run() throws X;
    }

    /** Returns {@code true} if a Varde task is bound to the current scope. */
    public static boolean isBound() {
        return CURRENT.isBound();
    }

    /** Returns the currently bound task, or {@code null} if called outside a task scope. */
    public static @Nullable Task<?> current() {
        return CURRENT.isBound() ? CURRENT.get() : null;
    }

    /** Returns the {@link Varde} instance that owns the current scope, or {@code null} if unbound. */
    public static @Nullable Varde currentOwner() {
        return CURRENT_OWNER.isBound() ? CURRENT_OWNER.get() : null;
    }

    /**
     * Returns the currently bound task if it is unbound to an owner or belongs to {@code owner};
     * returns {@code null} if called outside a task scope or if the bound scope belongs to a
     * different {@link Varde} instance.
     */
    @SuppressWarnings("ReferenceEquality") // Intentional engine-instance identity check
    static @Nullable Task<?> currentFor(Varde owner) {
        Objects.requireNonNull(owner, "owner");
        if (!CURRENT.isBound()) {
            return null;
        }
        if (CURRENT_OWNER.isBound() && CURRENT_OWNER.get() != owner) {
            return null;
        }
        return CURRENT.get();
    }

    /**
     * Returns the currently bound task for {@code owner}, or throws {@link IllegalStateException}
     * if outside a task scope or if the active scope belongs to a different {@link Varde} instance.
     */
    @SuppressWarnings("ReferenceEquality") // Intentional engine-instance identity check
    static Task<?> requireCurrentFor(Varde owner) {
        Objects.requireNonNull(owner, "owner");
        Task<?> task = requireCurrent();
        if (CURRENT_OWNER.isBound() && CURRENT_OWNER.get() != owner) {
            throw new IllegalStateException("Active TopicScope belongs to a different Varde instance");
        }
        return task;
    }

    /**
     * Returns the currently bound task, or throws {@link IllegalStateException} if called outside
     * a task scope.
     */
    public static Task<?> requireCurrent() {
        if (!CURRENT.isBound()) {
            throw new IllegalStateException("No active Varde task bound in TopicScope");
        }
        return CURRENT.get();
    }

    /** Runs {@code op} with {@code task} bound as the current {@link TopicScope} task. */
    public static <R, X extends Throwable> R call(Task<?> task, ScopedValue.CallableOp<R, X> op) throws X {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(op, "op");
        return ScopedValue.where(CURRENT, task).call(op);
    }

    /** Runs {@code op} with {@code task} and its owning {@code owner} bound in {@link TopicScope}. */
    public static <R, X extends Throwable> R call(Varde owner, Task<?> task, ScopedValue.CallableOp<R, X> op) throws X {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(op, "op");
        return ScopedValue.where(CURRENT_OWNER, owner).where(CURRENT, task).call(op);
    }

    /** Runs {@code op} with {@code owner} bound as the owning {@link Varde} (e.g. for batch handlers). */
    public static <R, X extends Throwable> R callWithOwner(Varde owner, ScopedValue.CallableOp<R, X> op) throws X {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(op, "op");
        return ScopedValue.where(CURRENT_OWNER, owner).call(op);
    }

    /** Runs {@code action} with {@code task} bound as the current {@link TopicScope} task. */
    public static <X extends Throwable> void run(Task<?> task, ScopedAction<X> action) throws X {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(action, "action");
        ScopedValue.where(CURRENT, task).call(() -> {
            action.run();
            return null;
        });
    }

    /** Runs {@code action} with {@code task} and its owning {@code owner} bound in {@link TopicScope}. */
    public static <X extends Throwable> void run(Varde owner, Task<?> task, ScopedAction<X> action) throws X {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(action, "action");
        ScopedValue.where(CURRENT_OWNER, owner).where(CURRENT, task).call(() -> {
            action.run();
            return null;
        });
    }

    /**
     * For companion modules: runs {@code op}, which is application code, where registering a new
     * {@link Task#onCommit(CommitHook)} on the current task would lose or repeat the work. Modules that
     * stage through a commit hook check {@link #stagingRefusal()} and throw instead.
     *
     * @param refusal where this is and what to do instead, worded to follow "can't be called "
     */
    public static <R extends @Nullable Object, X extends Throwable> R callWithoutStaging(
        String refusal,
        ScopedValue.CallableOp<R, X> op
    ) throws X {
        Objects.requireNonNull(refusal, "refusal");
        Objects.requireNonNull(op, "op");
        return ScopedValue.where(STAGING_REFUSAL, refusal).call(op);
    }

    /** Why a commit hook can't be registered on the current task here, or null if it can. */
    public static @Nullable String stagingRefusal() {
        return STAGING_REFUSAL.isBound() ? STAGING_REFUSAL.get() : null;
    }
}
