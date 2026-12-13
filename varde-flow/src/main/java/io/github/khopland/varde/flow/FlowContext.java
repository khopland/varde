package io.github.khopland.varde.flow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.flow.FlowFn.ThrowingConsumer;
import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingRunnable;
import io.github.khopland.varde.flow.FlowFn.ThrowingSupplier;

import org.jspecify.annotations.Nullable;

/**
 * The {@link Flow} of one activation: replays the run's journal in order and records new entries, each in a
 * transaction fenced on the activation number (see {@link FlowStore}).
 *
 * <p>Anything that must end the activation (a timer that is not due, a {@link NonDeterminismException}, a lost fence,
 * a failed journal write) is remembered in {@link #abort()} and thrown again by every later call, so workflow code
 * that catches it cannot carry on as if nothing happened; the driver acts on it once {@link Workflow#run} returns.
 */
final class FlowContext implements Flow, StepRunner {

    private static final String TEXT = "text";

    private final WorkflowDefinition<?, ?> def;
    private final FlowRuntime rt;
    private final FlowTestHooks hooks;
    private final Task<?> task;
    private final UUID runId;
    private final FlowStore.Activation activation;
    private final Map<Integer, FlowStore.Event> journal;
    private final int journalSize;
    private final AtomicBoolean busy = new AtomicBoolean();
    private final IdentityHashMap<Object, Object> proxies = new IdentityHashMap<>();

    private int seq;
    private @Nullable Throwable abort;

    FlowContext(WorkflowDefinition<?, ?> def, FlowRuntime rt, FlowTestHooks hooks, Task<?> task, UUID runId,
                FlowStore.Activation activation, Map<Integer, FlowStore.Event> journal) {
        this.def = def;
        this.rt = rt;
        this.hooks = hooks;
        this.task = task;
        this.runId = runId;
        this.activation = activation;
        this.journal = journal;
        this.journalSize = journal.keySet().stream().mapToInt(Integer::intValue).max().orElse(0);
    }

    /** What ended this activation early, if anything. */
    @Nullable Throwable abort() {
        return abort;
    }

    /** Throws if the workflow returned before replaying every journal entry (code was removed since). */
    void verifyFullyReplayed() {
        if (seq < journalSize) {
            FlowStore.Event next = journal.get(seq + 1);
            String what = next != null ? next.kind().describe(next.name()) : "an entry";
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name() + "' returned after "
                + seq + " journal entries, but its journal has " + journalSize + " (next: " + what + " at position "
                + (seq + 1) + "). The workflow code no longer makes calls the run already recorded."));
        }
    }

    // -------------------------------------------------------------------------
    // Identity
    // -------------------------------------------------------------------------

    @Override
    public UUID runId() {
        return runId;
    }

    @Override
    public String workflowName() {
        return def.name();
    }

    @Override
    public String businessKey() {
        return activation.businessKey();
    }

    @Override
    public int workflowVersion() {
        return activation.version();
    }

    // -------------------------------------------------------------------------
    // Steps
    // -------------------------------------------------------------------------

    @Override
    public <S> S use(S service) {
        Objects.requireNonNull(service, "service");
        synchronized (proxies) {
            @SuppressWarnings("unchecked")
            S proxy = (S) proxies.computeIfAbsent(service, s -> StepProxy.create(this, s));
            return proxy;
        }
    }

    @Override
    public String useName() {
        return "flow.use";
    }

    @Override
    public <T> T step(ThrowingSupplier<T> action) throws Exception {
        return step("step", action);
    }

    @Override
    public <T> T step(String name, ThrowingSupplier<T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return cast(runStep(name, CheckpointValues.Declared.NONE, false, _ -> action.get()));
    }

    @Override
    public <T> T step(String name, TypeRef<T> type, ThrowingSupplier<T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return cast(runStep(name, CheckpointValues.Declared.exact(type.type()), false, _ -> action.get()));
    }

    @Override
    public void run(ThrowingRunnable action) throws Exception {
        run("run", action);
    }

    @Override
    public void run(String name, ThrowingRunnable action) throws Exception {
        Objects.requireNonNull(action, "action");
        runStep(name, CheckpointValues.Declared.NONE, true, _ -> {
            action.run();
            return null;
        });
    }

    @Override
    public <T> T call(ThrowingFunction<String, T> action) throws Exception {
        return call("call", action);
    }

    @Override
    public <T> T call(String name, ThrowingFunction<String, T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return cast(runStep(name, CheckpointValues.Declared.NONE, false, action::apply));
    }

    @Override
    public <T> T call(String name, TypeRef<T> type, ThrowingFunction<String, T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return cast(runStep(name, CheckpointValues.Declared.exact(type.type()), false, action::apply));
    }

    @Override
    public void callVoid(ThrowingConsumer<String> action) throws Exception {
        callVoid("call", action);
    }

    @Override
    public void callVoid(String name, ThrowingConsumer<String> action) throws Exception {
        Objects.requireNonNull(action, "action");
        runStep(name, CheckpointValues.Declared.NONE, true, key -> {
            action.accept(key);
            return null;
        });
    }

    @Override
    public @Nullable Object runStep(String name, CheckpointValues.Declared declared, boolean isVoid, StepBody body)
        throws Exception {
        Objects.requireNonNull(name, "name");
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.STEP, name);
            if (recorded != null) {
                return replay(recorded, declared, isVoid);
            }
            String key = idempotencyKey(position);
            long started = System.nanoTime();
            Object value = ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> body.run(key));
            CheckpointValues.Stored stored = isVoid ? CheckpointValues.voidResult() : encode(name, value, declared);
            record(position, EventKind.STEP, name, stored, elapsedMs(started), null);
            return value;
        } finally {
            exit();
        }
    }

    @Override
    public <T> T transact(ThrowingFunction<Connection, T> action) throws Exception {
        return transact("transact", action);
    }

    @Override
    public <T> T transact(String name, ThrowingFunction<Connection, T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return cast(transaction(name, CheckpointValues.Declared.NONE, false, action::apply));
    }

    @Override
    public <T> T transact(String name, TypeRef<T> type, ThrowingFunction<Connection, T> action) throws Exception {
        Objects.requireNonNull(action, "action");
        return cast(transaction(name, CheckpointValues.Declared.exact(type.type()), false, action::apply));
    }

    @Override
    public void transactVoid(ThrowingConsumer<Connection> action) throws Exception {
        transactVoid("transact", action);
    }

    @Override
    public void transactVoid(String name, ThrowingConsumer<Connection> action) throws Exception {
        Objects.requireNonNull(action, "action");
        transaction(name, CheckpointValues.Declared.NONE, true, conn -> {
            action.accept(conn);
            return null;
        });
    }

    /** A transaction's work on the journal transaction's connection. */
    @FunctionalInterface
    private interface TxBody {
        @Nullable Object run(Connection conn) throws Exception;
    }

    private @Nullable Object transaction(String name, CheckpointValues.Declared declared, boolean isVoid, TxBody body)
        throws Exception {
        Objects.requireNonNull(name, "name");
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.TRANSACT, name);
            if (recorded != null) {
                return replay(recorded, declared, isVoid);
            }
            String key = idempotencyKey(position);
            long started = System.nanoTime();
            Instant now = rt.now();
            FlowStore store = rt.flowStore();
            Object value;
            try (Connection conn = store.dataSource().getConnection()) {
                boolean autoCommit = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    // The fence first: it locks the run, so a newer activation cannot start until this commits.
                    if (!store.fence(conn, runId, activation.activation(), now)) {
                        conn.rollback();
                        throw abort(fenceLost(name));
                    }
                    value = ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> body.run(conn));
                    CheckpointValues.Stored stored = isVoid ? CheckpointValues.voidResult() : encode(name, value, declared);
                    store.insertEvent(conn, runId, activation.generation(), position, EventKind.TRANSACT, name, stored,
                        elapsedMs(started), now);
                    conn.commit();
                } catch (Throwable t) {
                    rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    restoreAutoCommit(conn, autoCommit);
                }
            }
            recorded();
            return value;
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Deterministic time and randomness
    // -------------------------------------------------------------------------

    @Override
    public Instant now() {
        return sideValue(EventKind.NOW, "now", Instant.class, rt::now, Instant::toString, Instant::parse);
    }

    @Override
    public UUID uuid() {
        return sideValue(EventKind.UUID, "uuid", UUID.class, UUID::randomUUID, UUID::toString, UUID::fromString);
    }

    @Override
    public long randomLong() {
        return sideValue(EventKind.RANDOM, "randomLong", Long.class, () -> ThreadLocalRandom.current().nextLong(),
            String::valueOf, Long::valueOf);
    }

    /** A value recorded as plain text on first use and replayed after that. */
    private <V> V sideValue(EventKind kind, String name, Class<V> type, Supplier<V> fresh,
                            Function<V, String> print, Function<String, V> parse) {
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, kind, name);
            if (recorded != null) {
                return parse.apply(text(recorded));
            }
            V value = fresh.get();
            record(position, kind, name, textValue(type, print.apply(value)), 0, null);
            return value;
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Timers
    // -------------------------------------------------------------------------

    @Override
    public void sleep(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must be >= 0");
        }
        timer("sleep", () -> rt.now().plus(duration));
    }

    @Override
    public void sleepUntil(Instant target) {
        Objects.requireNonNull(target, "target");
        timer("sleepUntil", () -> target);
    }

    private void timer(String name, Supplier<Instant> target) {
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.TIMER, name);
            Instant due;
            if (recorded != null) {
                due = Instant.parse(text(recorded));
            } else {
                due = target.get();
                record(position, EventKind.TIMER, name, textValue(Instant.class, due.toString()), 0, null);
            }
            Instant now = rt.now();
            if (now.isBefore(due)) {
                throw abort(ActivationExit.park(Duration.between(now, due)));
            }
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Live state
    // -------------------------------------------------------------------------

    @Override
    public <V> void publish(StateKey<V> key, @Nullable V value) {
        Objects.requireNonNull(key, "key");
        enter(key.name());
        try {
            int position = ++seq;
            if (recorded(position, EventKind.STATE, key.name()) != null) {
                return;
            }
            CheckpointValues.Stored state = value == null
                ? null
                : encode("publish " + key.name(), value, CheckpointValues.Declared.exact(key.valueType().type()));
            Instant now = rt.now();
            record(position, EventKind.STATE, key.name(), CheckpointValues.voidResult(), 0,
                conn -> rt.flowStore().writeState(conn, runId, key.name(), state, now));
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Journal
    // -------------------------------------------------------------------------

    /** Extra SQL committed with a journal entry. */
    @FunctionalInterface
    private interface SqlAction {
        void run(Connection conn) throws SQLException;
    }

    /** The recorded entry at {@code position}, checked against what the code does now; null if none. */
    private FlowStore.@Nullable Event recorded(int position, EventKind kind, String name) {
        FlowStore.Event event = journal.get(position);
        if (event == null) {
            return null;
        }
        if (event.kind() != kind || !event.name().equals(name)) {
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name() + "' recorded "
                + event.kind().describe(event.name()) + " at position " + position + ", but the workflow now makes "
                + kind.describe(name) + " there. Workflow code must make the same calls in the same order on every"
                + " activation; restore the previous order, or let runs started before the change finish first."));
        }
        return event;
    }

    private @Nullable Object replay(FlowStore.Event event, CheckpointValues.Declared declared, boolean isVoid) {
        boolean storedVoid = CheckpointValues.VOID.equals(event.value().contentType());
        if (storedVoid != isVoid) {
            throw abort(new NonDeterminismException("Position " + event.seq() + " (" + event.kind().describe(event.name())
                + ") of run " + runId + (storedVoid ? " has no result, but the step now returns one"
                : " has a result, but the step now returns none")));
        }
        if (isVoid) {
            return null;
        }
        try {
            return rt.values().decode(event.name(), event.value(), declared, rt.engineCodecs());
        } catch (CheckpointException e) {
            throw abort(e);
        }
    }

    /** Records a new entry in a fenced transaction, with {@code extra} SQL committed together with it. */
    private void record(int position, EventKind kind, String name, CheckpointValues.Stored value, long durationMs,
                        @Nullable SqlAction extra) {
        FlowStore store = rt.flowStore();
        Instant now = rt.now();
        try (Connection conn = store.dataSource().getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                if (!store.fence(conn, runId, activation.activation(), now)) {
                    conn.rollback();
                    throw abort(fenceLost(name));
                }
                if (extra != null) {
                    extra.run(conn);
                }
                store.insertEvent(conn, runId, activation.generation(), position, kind, name, value, durationMs, now);
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(conn, e);
                throw e;
            } finally {
                restoreAutoCommit(conn, autoCommit);
            }
        } catch (SQLException e) {
            throw abort(new VardeException("Failed to record " + kind.describe(name) + " of run " + runId, e));
        }
        recorded();
    }

    /** After every new entry: the activation made progress, so it may run longer. */
    private void recorded() {
        task.extendDeadline(def.options().activationDeadline());
        if (hooks.crashAfterWrite(def.name(), activation.businessKey())) {
            throw abort(ActivationExit.crash());
        }
    }

    private CheckpointValues.Stored encode(String name, @Nullable Object value, CheckpointValues.Declared declared) {
        try {
            return rt.values().encode(name, value, declared, rt.engineCodecs());
        } catch (CheckpointException e) {
            throw abort(e);
        }
    }

    private FenceLostException fenceLost(String name) {
        return new FenceLostException("Activation " + activation.activation() + " of run " + runId + " of workflow '"
            + def.name() + "' was superseded by a newer activation before it could record '" + name + "'");
    }

    private String idempotencyKey(int position) {
        return def.name() + "/" + runId + "/" + position;
    }

    private static CheckpointValues.Stored textValue(Class<?> type, String text) {
        return new CheckpointValues.Stored(type.getName(), TEXT, text.getBytes(StandardCharsets.UTF_8));
    }

    private static String text(FlowStore.Event event) {
        return new String(event.value().payload(), StandardCharsets.UTF_8);
    }

    private static long elapsedMs(long startedNanos) {
        return (System.nanoTime() - startedNanos) / 1_000_000L;
    }

    // A step's T may be null when its action returned null; the cast is what the generic signature promises.
    @SuppressWarnings({"unchecked", "NullAway", "TypeParameterUnusedInFormals"})
    private static <T> T cast(@Nullable Object value) {
        return (T) value;
    }

    // -------------------------------------------------------------------------
    // Call discipline
    // -------------------------------------------------------------------------

    private void enter(String name) {
        Throwable failed = abort;
        if (failed != null) {
            throw rethrow(failed);
        }
        if (!busy.compareAndSet(false, true)) {
            throw new IllegalStateException("Flow call '" + name + "' made inside a step or concurrently with another"
                + " call; a workflow makes its Flow calls one after another on the workflow's thread");
        }
    }

    private void exit() {
        busy.set(false);
    }

    private <T extends Throwable> T abort(T failure) {
        if (abort == null) {
            abort = failure;
        }
        return failure;
    }

    private static RuntimeException rethrow(Throwable failure) {
        if (failure instanceof Error error) {
            throw error;
        }
        if (failure instanceof RuntimeException runtime) {
            return runtime;
        }
        return new VardeException("Activation ended: " + failure, failure);
    }

    private static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            conn.rollback();
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private static void restoreAutoCommit(Connection conn, boolean autoCommit) {
        try {
            conn.setAutoCommit(autoCommit);
        } catch (SQLException ignored) {
            // the pool discards a broken connection
        }
    }
}
