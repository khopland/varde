package io.github.khopland.varde.flow;

import java.sql.SQLException;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.flow.FlowFn.ThrowingConsumer;
import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingRunnable;
import io.github.khopland.varde.flow.FlowFn.ThrowingSupplier;

import org.jspecify.annotations.Nullable;

/**
 * The {@link Checkpoints} of one handler execution: replays stored step results in order and stores new ones.
 * Touches the database only once the handler runs its first step.
 */
final class CheckpointSession implements Checkpoints {

    private final Task<?> task;
    private final FlowRuntime runtime;
    private final AtomicBoolean inStep = new AtomicBoolean();
    private final IdentityHashMap<Object, Object> proxies = new IdentityHashMap<>();

    private @Nullable Map<Integer, CheckpointStore.Row> stored;
    private long origin;
    private @Nullable PayloadCodecs codecs;
    private int seq;
    private @Nullable CheckpointException failure;

    CheckpointSession(Task<?> task, FlowRuntime runtime) {
        this.task = task;
        this.runtime = runtime;
    }

    /** True once this execution read or wrote checkpoints, so the task may have rows to delete on success. */
    boolean touched() {
        return stored != null;
    }

    /** The code error that stopped this execution, if any; the task is dead-lettered with it. */
    @Nullable CheckpointException failure() {
        return failure;
    }

    @Override
    public <S> S use(S service) {
        Objects.requireNonNull(service, "service");
        synchronized (proxies) {
            @SuppressWarnings("unchecked")
            S proxy = (S) proxies.computeIfAbsent(service, s -> CheckpointProxy.create(this, s));
            return proxy;
        }
    }

    @Override
    public <T> T step(ThrowingSupplier<T> action) throws Exception {
        return step("step", action);
    }

    @Override
    public <T> T step(String name, ThrowingSupplier<T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return execute(name, CheckpointValues.Declared.NONE, _ -> action.get());
    }

    @Override
    public <T> T step(String name, TypeRef<T> type, ThrowingSupplier<T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return execute(name, CheckpointValues.Declared.exact(type.type()), _ -> action.get());
    }

    @Override
    public void run(ThrowingRunnable action) throws Exception {
        run("run", action);
    }

    @Override
    public void run(String name, ThrowingRunnable action) throws Exception {
        Objects.requireNonNull(action, "action");
        executeVoid(name, _ -> action.run());
    }

    @Override
    public <T> T call(ThrowingFunction<String, T> action) throws Exception {
        return call("call", action);
    }

    @Override
    public <T> T call(String name, ThrowingFunction<String, T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return execute(name, CheckpointValues.Declared.NONE, action);
    }

    @Override
    public <T> T call(String name, TypeRef<T> type, ThrowingFunction<String, T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return execute(name, CheckpointValues.Declared.exact(type.type()), action);
    }

    @Override
    public void callVoid(ThrowingConsumer<String> action) throws Exception {
        callVoid("call", action);
    }

    @Override
    public void callVoid(String name, ThrowingConsumer<String> action) throws Exception {
        Objects.requireNonNull(action, "action");
        executeVoid(name, action);
    }

    void executeVoid(String name, ThrowingConsumer<String> action) throws Exception {
        run(name, CheckpointValues.Declared.NONE, true, key -> {
            action.accept(key);
            return null;
        });
    }

    @SuppressWarnings({"unchecked", "NullAway"}) // a step's T may be null when its action returned null
    <T> T execute(String name, CheckpointValues.Declared declared, ThrowingFunction<String, T> action)
        throws Exception {
        return (T) run(name, declared, false, action::apply);
    }

    /** Runs or replays the next step. */
    @Nullable Object run(String name, CheckpointValues.Declared declared, boolean isVoid,
                         StepBody action) throws Exception {
        Objects.requireNonNull(name, "name");
        if (failure != null) {
            throw failure;
        }
        if (!inStep.compareAndSet(false, true)) {
            throw new IllegalStateException("Checkpoint step '" + name + "' started inside another step or"
                + " concurrently with one; steps of a task must run one after another on the handler's thread");
        }
        try {
            int position = ++seq;
            Map<Integer, CheckpointStore.Row> rows = rows();
            CheckpointStore.Row existing = rows.get(position);
            if (existing != null) {
                return replay(existing, name, declared, isVoid);
            }
            String key = task.topic() + ":" + origin + ":" + position;
            Object value = ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> action.run(key));
            CheckpointValues.Stored encoded = isVoid
                ? CheckpointValues.voidResult()
                : guard(() -> runtime.values().encode(name, value, declared, codecs()));
            CheckpointStore.Row winner =
                runtime.store().insert(task.id(), position, origin, name, encoded, runtime.now());
            if (winner != null) {
                // Another execution of this task stored the step first; its result is the one later attempts replay.
                rows.put(position, winner);
                return replay(winner, name, declared, isVoid);
            }
            rows.put(position, new CheckpointStore.Row(position, origin, name, encoded));
            return value;
        } finally {
            inStep.set(false);
        }
    }

    private @Nullable Object replay(CheckpointStore.Row row, String name, CheckpointValues.Declared declared,
                                    boolean isVoid) {
        if (!row.name().equals(name)) {
            throw fail(new CheckpointException("Checkpoint " + row.seq() + " of task " + task.id() + " was saved by"
                + " step '" + row.name() + "', but the handler now runs '" + name + "' at that position. Steps"
                + " must run in the same order on every attempt; restore the previous order or discard the task."));
        }
        boolean storedVoid = CheckpointValues.VOID.equals(row.value().contentType());
        if (storedVoid != isVoid) {
            throw fail(new CheckpointException("Checkpoint " + row.seq() + " ('" + name + "') of task " + task.id()
                + (storedVoid ? " has no result, but the step now returns one" : " has a result, but the step now returns none")));
        }
        if (isVoid) {
            return null;
        }
        return guard(() -> runtime.values().decode(name, row.value(), declared, codecs()));
    }

    private Map<Integer, CheckpointStore.Row> rows() throws SQLException {
        Map<Integer, CheckpointStore.Row> rows = stored;
        if (rows == null) {
            Long revivedFrom = task.revivedFrom();
            rows = runtime.store().load(task.id(), revivedFrom);
            // Keys stay those of the first task of a revive chain. Without adopted rows the predecessor stopped in
            // its first step, which it ran under its own id.
            origin = rows.isEmpty()
                ? (revivedFrom != null ? revivedFrom : task.id())
                : rows.values().iterator().next().origin();
            stored = rows;
        }
        return rows;
    }

    private PayloadCodecs codecs() {
        PayloadCodecs resolved = codecs;
        if (resolved == null) {
            resolved = Objects.requireNonNull(runtime.codecsFor(task), "CheckpointCodecs returned null");
            codecs = resolved;
        }
        return resolved;
    }

    /**
     * Runs {@code body}, recording a {@link CheckpointException} (a code error) so the task is dead-lettered. Other
     * failures (a key store or codec outage) propagate and follow the topic's retry policy.
     */
    private <R> R guard(Supplier<R> body) {
        try {
            return body.get();
        } catch (CheckpointException e) {
            throw fail(e);
        }
    }

    /** A step's work, given the step's idempotency key. */
    @FunctionalInterface
    interface StepBody {
        @Nullable Object run(String idempotencyKey) throws Exception;
    }

    private CheckpointException fail(CheckpointException e) {
        if (failure == null) {
            failure = e;
        }
        return e;
    }
}
