package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadFactory;
import java.util.function.Consumer;

import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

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
 * In code that hops between threads (such as reactive code), callers can bypass thread-bound scoping
 * altogether using {@link Topic#from(Task)}.
 *
 * <p>A handler that does several things at once gives its threads the scope, the logging context and the trace with
 * {@link #capture()}.
 */
public final class TopicScope {

    private static final ScopedValue<Task<?>> CURRENT = ScopedValue.newInstance();
    private static final ScopedValue<Varde> CURRENT_OWNER = ScopedValue.newInstance();
    private static final ScopedValue<String> STAGING_REFUSAL = ScopedValue.newInstance();
    private static final ScopedValue<List<Consumer<Boolean>>> COMPLETIONS = ScopedValue.newInstance();
    private static final ScopedValue<Map<String, String>> HEADERS = ScopedValue.newInstance();

    private TopicScope() {}

    /**
     * Void-returning action that may throw a checked exception, used with {@link #run(Task, ScopedAction)}.
     *
     * @param <X> exception type
     */
    @FunctionalInterface
    public interface ScopedAction<X extends Throwable> extends ScopedValue.CallableOp<@Nullable Void, X> {
        void run() throws X;

        @Override
        default @Nullable Void call() throws X {
            run();
            return null;
        }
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
        return CURRENT_OWNER.isBound() && CURRENT_OWNER.get() != owner ? null : current();
    }

    /**
     * Returns the currently bound task for {@code owner}, or throws {@link IllegalStateException}
     * if outside a task scope or if the active scope belongs to a different {@link Varde} instance.
     */
    static Task<?> requireCurrentFor(Varde owner) {
        requireCurrent();
        Task<?> task = currentFor(owner);
        if (task == null) {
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
    public static <R extends @Nullable Object, X extends Throwable> R call(Task<?> task, ScopedValue.CallableOp<R, X> op) throws X {
        Objects.requireNonNull(task, "task");
        return ScopedValue.where(CURRENT, task).call(op);
    }

    /** Runs {@code op} with {@code task} and its owning {@code owner} bound in {@link TopicScope}. */
    public static <R extends @Nullable Object, X extends Throwable> R call(
        Varde owner, Task<?> task, ScopedValue.CallableOp<R, X> op
    ) throws X {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(task, "task");
        return ScopedValue.where(CURRENT_OWNER, owner).where(CURRENT, task).call(op);
    }

    /** Runs {@code op} with {@code owner} bound as the owning {@link Varde} (e.g. for batch handlers). */
    public static <R, X extends Throwable> R callWithOwner(Varde owner, ScopedValue.CallableOp<R, X> op) throws X {
        Objects.requireNonNull(owner, "owner");
        return ScopedValue.where(CURRENT_OWNER, owner).call(op);
    }

    /** Runs {@code action} with {@code task} bound as the current {@link TopicScope} task. */
    public static <X extends Throwable> void run(Task<?> task, ScopedAction<X> action) throws X {
        call(task, action);
    }

    /** Runs {@code action} with {@code task} and its owning {@code owner} bound in {@link TopicScope}. */
    public static <X extends Throwable> void run(Varde owner, Task<?> task, ScopedAction<X> action) throws X {
        call(owner, task, action);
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
        return ScopedValue.where(STAGING_REFUSAL, refusal).call(op);
    }

    /**
     * For companion modules: inside a commit hook, runs {@code action} once the transaction of the hook has ended, with whether
     * it committed. The connection is gone by then. It gets {@code false} too if nobody knows. The hook may run again
     * afterwards, and then registers its action again.
     *
     * <p>If the handler's own transaction goes back to a savepoint from before the hook, the action gets {@code false} while that
     * transaction is still open. What the action then writes in it may be undone as well.
     *
     * @return false if this is not called on the thread of a hook, so that nothing will run the action
     */
    public static boolean afterCompletion(Consumer<Boolean> action) {
        Objects.requireNonNull(action, "action");
        return COMPLETIONS.isBound() && COMPLETIONS.get().add(action);
    }

    /** For the engine: runs {@code op}, which calls commit hooks, and collects what they give {@link #afterCompletion}. */
    public static <R extends @Nullable Object, X extends Throwable> R callWithCompletions(
        List<Consumer<Boolean>> completions,
        ScopedValue.CallableOp<R, X> op
    ) throws X {
        return ScopedValue.where(COMPLETIONS, completions).call(op);
    }

    /** Why a commit hook can't be registered on the current task here, or null if it can. */
    public static @Nullable String stagingRefusal() {
        return STAGING_REFUSAL.isBound() ? STAGING_REFUSAL.get() : null;
    }

    /**
     * Runs {@code op}, in which every push gets the header {@code key}, unless it sets that
     * header itself. For where work comes in, such as a web request:
     * {@code TopicScope.callWithHeader(HeaderKey.TENANT_ID, tenant, () -> service.placeOrder(order))}.
     *
     * <p>The tasks hand it on to the tasks they push only if it is one of {@link Varde.Builder#propagateHeaders}.
     */
    public static <V, R extends @Nullable Object, X extends Throwable> R callWithHeader(
        HeaderKey<V> key, V value, ScopedValue.CallableOp<R, X> op
    ) throws X {
        return callWithHeaders(Map.of(Objects.requireNonNull(key, "key").name(), key.encode(value)), op);
    }

    /** {@link #callWithHeader} for several headers. Those of a scope around this one stay, unless they are in {@code headers}. */
    public static <R extends @Nullable Object, X extends Throwable> R callWithHeaders(
        Map<String, String> headers, ScopedValue.CallableOp<R, X> op
    ) throws X {
        Map<String, String> all = new LinkedHashMap<>(headers());
        all.putAll(headers);
        return ScopedValue.where(HEADERS, Map.copyOf(all)).call(op);
    }

    /** {@link #callWithHeader} for code that returns nothing. */
    public static <V, X extends Throwable> void runWithHeader(HeaderKey<V> key, V value, ScopedAction<X> action) throws X {
        callWithHeader(key, value, action);
    }

    /** The headers that {@link #callWithHeader} has set around this. */
    public static Map<String, String> headers() {
        return HEADERS.isBound() ? HEADERS.get() : Map.of();
    }

    /**
     * What this thread has that belongs to the task it runs, for threads that do a part of the task's work: this scope, the
     * SLF4J MDC, and the trace or observation of the {@linkplain VardeObserver observers}. No new span begins.
     *
     * {@snippet :
     * TopicScope.Context context = TopicScope.capture();
     * try (var scope = StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(),
     *         config -> config.withThreadFactory(context.threadFactory(Thread.ofVirtual().factory())))) {
     *     scope.fork(() -> stock.reserve(task.payload()));
     *     scope.fork(() -> varde.push(RECEIPTS, task.identifier(), receipt));
     *     scope.join();
     * }
     * }
     *
     * <p>It works the same with an {@code ExecutorService}. Wait for the threads before the handler returns: from then on,
     * they can't push or register hooks any more.
     */
    public static Context capture() {
        return new Context();
    }

    /** What {@link #capture} found. It can be used on many threads, also at the same time. */
    public static final class Context {

        private final List<Binding<?>> bindings = new ArrayList<>();
        private final @Nullable Map<String, String> mdc = MDC.getCopyOfContextMap();
        private final VardeObserver.ContextSnapshot observers;

        private record Binding<T>(ScopedValue<T> key, T value) {
            ScopedValue.Carrier on(ScopedValue.@Nullable Carrier carrier) {
                return carrier == null ? ScopedValue.where(key, value) : carrier.where(key, value);
            }
        }

        private Context() {
            bind(CURRENT);
            bind(CURRENT_OWNER);
            bind(STAGING_REFUSAL);
            bindings.add(new Binding<>(HEADERS, headers())); // also when there are none, or it would see those of the other thread
            observers = currentOwner() instanceof VardeEngine engine ? engine.captureContext() : VardeObserver.ContextSnapshot.NOOP;
        }

        private <T> void bind(ScopedValue<T> key) {
            if (key.isBound()) {
                bindings.add(new Binding<>(key, key.get()));
            }
        }

        /** Runs {@code op} with the captured context on this thread, which gets back what it had after it. */
        public <R extends @Nullable Object, X extends Throwable> R call(ScopedValue.CallableOp<R, X> op) throws X {
            Map<String, String> before = MDC.getCopyOfContextMap();
            setMdc(mdc);
            try (VardeObserver.Scope _ = observers.attach()) {
                ScopedValue.Carrier carrier = null;
                for (Binding<?> binding : bindings) {
                    carrier = binding.on(carrier);
                }
                return Objects.requireNonNull(carrier).call(op);
            } finally {
                setMdc(before);
            }
        }

        /** {@code task}, with the captured context wherever it runs. */
        @SuppressWarnings("FunctionalInterfaceClash") // as in ExecutorService.submit
        public <R extends @Nullable Object> Callable<R> wrap(Callable<R> task) {
            Objects.requireNonNull(task, "task");
            return () -> this.<R, Exception>call(task::call);
        }

        /** {@code task}, with the captured context wherever it runs. */
        @SuppressWarnings("FunctionalInterfaceClash")
        public Runnable wrap(Runnable task) {
            Objects.requireNonNull(task, "task");
            return () -> this.<@Nullable Void, RuntimeException>call(() -> {
                task.run();
                return null;
            });
        }

        /** Makes threads that have the captured context. For threads that belong to this task only, not for a pool. */
        public ThreadFactory threadFactory(ThreadFactory factory) {
            Objects.requireNonNull(factory, "factory");
            return task -> factory.newThread(wrap(task));
        }

        private static void setMdc(@Nullable Map<String, String> context) {
            if (context == null || context.isEmpty()) {
                MDC.clear();
            } else {
                MDC.setContextMap(context);
            }
        }
    }
}
