package io.github.khopland.varde;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Thread-scoped binding of the currently executing {@link Task}, backed by Java 25
 * {@link ScopedValue}.
 *
 * <p>The Varde engine binds this scope automatically around every {@link TaskHandler} invocation,
 * every {@link CommitHook} execution, and every per-task {@link io.github.khopland.varde.steps.Pipeline}
 * step ({@code withEach} and {@code afterEach}). When bound, calls to {@link Topic} and
 * {@link KeyTopic} push methods automatically stage downstream tasks on the current task so they
 * commit atomically with the current task and record {@code parentId}/{@code rootId} lineage.
 *
 * <p>Custom {@link BatchHandler} implementations that iterate over tasks individually may bind
 * this scope explicitly with {@link #run(Task, ScopedAction)} or {@link #call(Task, ScopedValue.CallableOp)}.
 * In thread-hopping contexts (such as Kotlin coroutines), callers can bypass thread-bound scoping
 * altogether using {@link Topic#from(Task)} or {@link KeyTopic#from(Task)}.
 */
public final class TopicScope {

    private static final ScopedValue<Task<?>> CURRENT = ScopedValue.newInstance();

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

    /** Runs {@code action} with {@code task} bound as the current {@link TopicScope} task. */
    public static <X extends Throwable> void run(Task<?> task, ScopedAction<X> action) throws X {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(action, "action");
        ScopedValue.where(CURRENT, task).call(() -> {
            action.run();
            return null;
        });
    }
}
