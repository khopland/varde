package io.github.khopland.varde.flow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.flow.FlowFn.ThrowingBiFunction;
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
 * that catches it cannot carry on as if nothing happened; the driver acts on it once {@link WorkflowHandler#run} returns.
 *
 * <p>Each branch of a parallel block has a context of its own on its own thread. The block does not wait for a branch
 * it no longer needs (the losers of a race, or all of them when the activation is interrupted): it interrupts the
 * branch and marks it abandoned, after which the branch can record nothing more.
 */
final class FlowContext implements Flow, StepRunner {

    private static final String TEXT = "text";
    /** Name of the entry that resolves a wait by its timer or deadline. */
    private static final String TIMEOUT = "timeout";
    private static final String COMP_BRANCH = "comp";
    private static final int SIGNAL_BATCH = 100;
    /** How often a run looks at a child that another run started, and which therefore wakes only that run. */
    private static final Duration FOREIGN_CHILD_POLL = Duration.ofSeconds(30);

    private sealed interface CompensationEntry {}

    /** {@code id} names the registration: its branch and its position there, the same on every replay. */
    private record Compensation(String id, String name, ThrowingRunnable action) implements CompensationEntry {}

    /**
     * What a losing branch of a race registered, read back from its journal when the run compensates. The branch may
     * still be running when the race is decided, and later activations do not run it at all.
     */
    private record LosingBranch(String path, ThrowingFunction<Flow, ?> branch) implements CompensationEntry {}

    private final WorkflowDefinition<?, ?> def;
    private final FlowRuntime rt;
    private final FlowTestHooks hooks;
    private final Task<?> task;
    private final UUID runId;
    private final FlowStore.Activation activation;
    private final String branchPath;
    private final Map<String, Map<Integer, FlowStore.Event>> allJournals;
    private final Map<Integer, FlowStore.Event> journal;
    private final int journalSize;
    private final boolean replayOnly;
    private final @Nullable FlowContext parent;
    /** Shared by all contexts of the activation: read-locked while one commits, see {@link #commit}. */
    private final ReadWriteLock commits;
    private final List<CompensationEntry> compensations = new ArrayList<>();
    private final AtomicBoolean busy = new AtomicBoolean();
    private final IdentityHashMap<Object, Object> proxies = new IdentityHashMap<>();

    private int seq;
    private int registeredCompensations;
    private @Nullable List<Compensation> resolvedCompensations;
    private volatile boolean abandoned;
    private volatile @Nullable Throwable abort;

    FlowContext(WorkflowDefinition<?, ?> def, FlowRuntime rt, FlowTestHooks hooks, Task<?> task, UUID runId,
                FlowStore.Activation activation, Map<String, Map<Integer, FlowStore.Event>> allJournals) {
        this(def, rt, hooks, task, runId, activation, allJournals, false);
    }

    FlowContext(WorkflowDefinition<?, ?> def, FlowRuntime rt, FlowTestHooks hooks, Task<?> task, UUID runId,
                FlowStore.Activation activation, Map<String, Map<Integer, FlowStore.Event>> allJournals,
                boolean replayOnly) {
        this(def, rt, hooks, task, runId, activation, "", allJournals, replayOnly, null);
    }

    private FlowContext(WorkflowDefinition<?, ?> def, FlowRuntime rt, FlowTestHooks hooks, Task<?> task, UUID runId,
                        FlowStore.Activation activation, String branchPath,
                        Map<String, Map<Integer, FlowStore.Event>> allJournals, boolean replayOnly,
                        @Nullable FlowContext parent) {
        this.def = def;
        this.rt = rt;
        this.hooks = hooks;
        this.task = task;
        this.runId = runId;
        this.activation = activation;
        this.branchPath = branchPath;
        this.allJournals = allJournals;
        this.journal = allJournals.getOrDefault(branchPath, Map.of());
        this.journalSize = journal.keySet().stream().mapToInt(Integer::intValue).max().orElse(0);
        this.replayOnly = replayOnly;
        this.parent = parent;
        this.commits = parent != null ? parent.commits : new ReentrantReadWriteLock();
    }

    /** The context of the branch at {@code path} of a parallel block of this context. */
    private FlowContext branch(String path) {
        return new FlowContext(def, rt, hooks, task, runId, activation, path, allJournals, replayOnly, this);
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

    @Override
    public int version(String changeId, int minSupported, int maxSupported) {
        Objects.requireNonNull(changeId, "changeId");
        if (changeId.isBlank()) {
            throw new IllegalArgumentException("changeId must not be blank");
        }
        if (minSupported > maxSupported) {
            throw new IllegalArgumentException("minSupported (" + minSupported + ") must be <= maxSupported ("
                + maxSupported + ")");
        }
        enter(changeId);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.VERSION, changeId);
            if (recorded != null) {
                int v;
                try {
                    v = Integer.parseInt(text(recorded));
                } catch (NumberFormatException e) {
                    throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                        + "' has an unreadable version marker '" + changeId + "' at position " + position + ": '"
                        + text(recorded) + "'"));
                }
                if (v < minSupported || v > maxSupported) {
                    throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                        + "' recorded version " + v + " for change '" + changeId + "' at position " + position
                        + ", which is outside the supported range [" + minSupported + ", " + maxSupported + "]"));
                }
                return v;
            }
            record(position, EventKind.VERSION, changeId, textValue(Integer.class, String.valueOf(maxSupported)), 0,
                null);
            return maxSupported;
        } finally {
            exit();
        }
    }

    @Override
    public boolean isCancelRequested() {
        if (activation.cancelRequested()) {
            return true;
        }
        try {
            return rt.flowStore().isCancelRequested(runId);
        } catch (SQLException e) {
            throw new VardeException("Failed to check cancellation of run " + runId, e);
        }
    }

    @Override
    public Optional<String> cancelReason() {
        if (activation.cancelReason() != null) {
            return Optional.of(activation.cancelReason());
        }
        try {
            return Optional.ofNullable(rt.flowStore().cancelReason(runId));
        } catch (SQLException e) {
            throw new VardeException("Failed to read cancellation reason of run " + runId, e);
        }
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
    public <T> T step(String name, StepOptions options, ThrowingSupplier<T> action) throws Exception {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(action, "action");
        return cast(runStepWithOptions(name, options, CheckpointValues.Declared.NONE, false, _ -> action.get()));
    }

    @Override
    public <T> T step(String name, StepOptions options, TypeRef<T> type, ThrowingSupplier<T> action) throws Exception {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(action, "action");
        return cast(runStepWithOptions(name, options, CheckpointValues.Declared.exact(type.type()), false,
            _ -> action.get()));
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
    public void run(String name, StepOptions options, ThrowingRunnable action) throws Exception {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(action, "action");
        runStepWithOptions(name, options, CheckpointValues.Declared.NONE, true, _ -> {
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
        return runStepWithOptions(name, StepOptions.defaults(), declared, isVoid, body);
    }

    private @Nullable Object runStepWithOptions(String name, StepOptions options, CheckpointValues.Declared declared,
                                                boolean isVoid, StepBody body) throws Exception {
        Objects.requireNonNull(name, "name");
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.STEP, name);
            if (recorded != null) {
                if (recorded.status() != 0) {
                    FlowError err = recorded.error() != null
                        ? recorded.error()
                        : new FlowError(RuntimeException.class.getName(), "Step failed", "");
                    throw new StepFailedException(name, err);
                }
                return replay(recorded, declared, isVoid);
            }
            String key = idempotencyKey(position);
            long started = System.nanoTime();
            Object value;
            try {
                value = attemptStep(key, options, body);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            } catch (Exception e) {
                if (!options.catchable()) {
                    throw e;
                }
                FlowError err = WorkflowDriver.errorOf(e);
                record(List.of(new NewEntry(position, EventKind.STEP, name, (short) 1,
                    CheckpointValues.voidResult(), err, elapsedMs(started))), null);
                throw new StepFailedException(name, err, e);
            }
            // Outside the retries: the step is done, so a result that cannot be recorded must not run it again.
            CheckpointValues.Stored stored = isVoid ? CheckpointValues.voidResult() : encode(name, value, declared);
            record(position, EventKind.STEP, name, stored, elapsedMs(started), null);
            return value;
        } finally {
            exit();
        }
    }

    /** Runs a step's body until it succeeds or its policy gives up, which throws the last failure. */
    private @Nullable Object attemptStep(String key, StepOptions options, StepBody body) throws Exception {
        RetryPolicy policy = options.retryPolicy();
        for (int attempt = 1; ; attempt++) {
            checkAbandoned();
            try {
                return executeStepAttempt(key, options.timeout(), body);
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (policy == null) {
                    throw e;
                }
                RetryPolicy.FailureKind kind = policy.classify(e);
                boolean exhausted = kind == RetryPolicy.FailureKind.COUNTED && attempt >= policy.maxAttempts();
                if (kind == RetryPolicy.FailureKind.DEAD_LETTER || exhausted) {
                    throw e;
                }
                Duration delay = WorkflowDriver.backoff(policy, attempt);
                if (delay.isPositive()) {
                    Thread.sleep(delay);
                }
            }
        }
    }

    /** One attempt. A body that outlives its timeout is interrupted, not waited for. */
    private static @Nullable Object executeStepAttempt(String key, @Nullable Duration timeout, StepBody body)
        throws Exception {
        if (timeout == null) {
            return ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> body.run(key));
        }
        FutureTask<@Nullable Object> attempt = new FutureTask<>(() ->
            ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(
                () -> FlowScope.<@Nullable Object, Exception>callWithoutStaging(() -> body.run(key))));
        Thread.ofVirtual().name("varde-flow-step").start(attempt);
        try {
            return attempt.get(TimeUnit.NANOSECONDS.convert(timeout), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw new TimeoutException("Step timed out after " + timeout);
        } catch (ExecutionException e) {
            switch (e.getCause()) {
                case Exception failure -> throw failure;
                case Error error -> throw error;
                case null, default -> throw new IllegalStateException("Unexpected step failure", e);
            }
        } finally {
            attempt.cancel(true);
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
                    store.insertEvent(conn, runId, activation.generation(), branchPath, position, EventKind.TRANSACT,
                        name, stored, elapsedMs(started), now);
                    commit(conn::commit);
                } catch (Throwable t) {
                    rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    FlowStore.restoreAutoCommit(conn, autoCommit);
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
                if (replayOnly) {
                    throw abort(ActivationExit.replayStopped());
                }
                throw abort(ActivationExit.park(Duration.between(now, due)));
            }
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Signals and composite waits
    // -------------------------------------------------------------------------

    @Override
    public <S> @Nullable S await(Class<S> signalType) {
        Objects.requireNonNull(signalType, "signalType");
        WaitResult result = awaitAny(List.of(Wait.signal(signalType)));
        if (result instanceof WaitResult.Signalled signalled) {
            return signalled.payload(signalType);
        }
        throw new IllegalStateException("A wait without a timer timed out: " + result);
    }

    @Override
    public <S> Optional<S> await(Class<S> signalType, Duration timeout) {
        return await(signalType, _ -> true, timeout);
    }

    @Override
    public <S> Optional<S> await(Class<S> signalType, Predicate<? super S> filter, Duration timeout) {
        Objects.requireNonNull(signalType, "signalType");
        WaitResult result = awaitAny(List.of(Wait.signalWhere(signalType, filter), Wait.timer(timeout)));
        return result instanceof WaitResult.Signalled signalled
            ? Optional.ofNullable(signalled.payload(signalType))
            : Optional.empty();
    }

    @Override
    public WaitResult awaitAny(Wait... waits) {
        Objects.requireNonNull(waits, "waits");
        return awaitAny(List.of(waits));
    }

    /**
     * A wait takes two journal positions: the first records that the wait was reached, with its deadline (so a
     * {@link Wait#timer} counts from the first visit); the second records how it ended (the received signal, or a
     * timeout). Both are written together when the wait can be decided at once.
     */
    @Override
    public WaitResult awaitAny(List<Wait> waits) {
        Objects.requireNonNull(waits, "waits");
        if (waits.isEmpty()) {
            throw new IllegalArgumentException("awaitAny needs at least one Wait");
        }
        List<Wait.Signal<?>> signals = new ArrayList<>();
        List<Wait.Child<?>> children = new ArrayList<>();
        StringJoiner joined = new StringJoiner("|");
        for (Wait wait : waits) {
            switch (Objects.requireNonNull(wait, "wait")) {
                case Wait.Signal<?> signal -> {
                    signals.add(signal);
                    joined.add(signal.signalName());
                }
                case Wait.Timer _ -> joined.add("timer");
                case Wait.Deadline _ -> joined.add("deadline");
                case Wait.Child<?> child -> {
                    children.add(child);
                    joined.add("child:" + child.handle().workflowName());
                }
            }
        }
        String name = joined.toString();
        enter(name);
        try {
            int openPosition = ++seq;
            int resultPosition = ++seq;
            FlowStore.Event opened = recorded(openPosition, EventKind.WAIT_ANY, name);
            Instant deadline;
            List<NewEntry> entries = new ArrayList<>(2);
            if (opened != null) {
                String text = text(opened);
                deadline = text.isEmpty() ? null : Instant.parse(text);
                FlowStore.Event result = journal.get(resultPosition);
                if (result != null) {
                    return replayWait(result, name, signals, children, deadline);
                }
                if (replayOnly) {
                    throw abort(ActivationExit.replayStopped());
                }
            } else {
                deadline = deadline(waits, rt.now());
                entries.add(new NewEntry(openPosition, EventKind.WAIT_ANY, name,
                    textValue(Instant.class, deadline == null ? "" : deadline.toString()), 0));
            }

            Duration poll = null;
            for (Wait.Child<?> childWait : children) {
                ChildPoll<?> child = pollChild(childWait.handle());
                ChildDone<?> done = child.done();
                if (done != null) {
                    entries.add(childDoneEntry(resultPosition, childWait.handle(), done));
                    record(entries, null);
                    return new WaitResult.ChildFinished(childWait.handle(), done.outcome());
                }
                if (!child.wakesThisRun()) {
                    poll = FOREIGN_CHILD_POLL;
                }
            }

            while (true) {
                Candidate match = signals.isEmpty() ? null : nextSignal(signals);
                if (match == null) {
                    break;
                }
                List<NewEntry> received = new ArrayList<>(entries);
                received.add(new NewEntry(resultPosition, EventKind.SIGNAL, match.condition().signalName(),
                    match.signal().payload(), 0));
                long signalId = match.signal().id();
                Instant now = rt.now();
                try {
                    record(received, conn -> {
                        if (!rt.flowStore().consumeSignal(conn, runId, signalId, activation.generation(), branchPath,
                            resultPosition, now)) {
                            throw new SignalTakenException();
                        }
                    });
                } catch (SignalTakenException _) {
                    continue; // a parallel branch took it first: look for the next one
                }
                return new WaitResult.Signalled(match.condition().signalType(), match.condition().signalName(),
                    match.payload());
            }
            Instant now = rt.now();
            if (deadline != null && !now.isBefore(deadline)) {
                entries.add(new NewEntry(resultPosition, EventKind.TIMER, TIMEOUT, CheckpointValues.voidResult(), 0));
                record(entries, null);
                return new WaitResult.TimedOut(deadline);
            }
            if (!entries.isEmpty()) {
                record(entries, null);
            }
            Duration untilDeadline = deadline == null ? null : Duration.between(now, deadline);
            throw abort(ActivationExit.park(earliest(untilDeadline, poll)));
        } finally {
            exit();
        }
    }

    private static @Nullable Duration earliest(@Nullable Duration a, @Nullable Duration b) {
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        return a.compareTo(b) <= 0 ? a : b;
    }

    /** Rolls back a wait whose signal another branch of the run consumed first. */
    private static final class SignalTakenException extends RuntimeException {
        SignalTakenException() {
            super("The signal was already consumed", null, false, false);
        }
    }

    private static @Nullable Instant deadline(List<Wait> waits, Instant now) {
        Instant earliest = null;
        for (Wait wait : waits) {
            Instant at = switch (wait) {
                case Wait.Timer timer -> now.plus(timer.duration());
                case Wait.Deadline deadline -> deadline.instant();
                case Wait.Signal<?> _ -> null;
                case Wait.Child<?> _ -> null;
            };
            if (at != null && (earliest == null || at.isBefore(earliest))) {
                earliest = at;
            }
        }
        return earliest;
    }

    private WaitResult replayWait(FlowStore.Event result, String name, List<Wait.Signal<?>> signals,
                                  List<Wait.Child<?>> children, @Nullable Instant deadline) {
        if (result.kind() == EventKind.SIGNAL) {
            for (Wait.Signal<?> signal : signals) {
                if (signal.signalName().equals(result.name())) {
                    return new WaitResult.Signalled(signal.signalType(), signal.signalName(),
                        decodeSignal(signal.signalType(), signal.signalName(), result.value()));
                }
            }
        } else if (result.kind() == EventKind.TIMER && TIMEOUT.equals(result.name()) && deadline != null) {
            return new WaitResult.TimedOut(deadline);
        } else if (result.kind() == EventKind.CHILD_DONE) {
            for (Wait.Child<?> child : children) {
                if (child.handle().runId().toString().equals(result.name())) {
                    return new WaitResult.ChildFinished(child.handle(), decodeChildDone(child.handle(), result));
                }
            }
        }
        throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name() + "' recorded "
            + result.kind().describe(result.name()) + " at position " + result.seq() + " as the result of wait '"
            + name + "', which the workflow no longer waits for"));
    }

    /** A pending signal one of the waits takes. */
    private record Candidate(Wait.Signal<?> condition, FlowStore.PendingSignal signal, @Nullable Object payload) {}

    /** The oldest unconsumed signal that one of {@code waits} takes (the first matching wait in order), or null. */
    private @Nullable Candidate nextSignal(List<Wait.Signal<?>> waits) {
        Set<String> names = new LinkedHashSet<>();
        for (Wait.Signal<?> wait : waits) {
            names.add(wait.signalName());
        }
        String[] wanted = names.toArray(String[]::new);
        long after = 0;
        while (true) {
            List<FlowStore.PendingSignal> batch;
            try {
                batch = rt.flowStore().pendingSignals(runId, wanted, after, SIGNAL_BATCH);
            } catch (SQLException e) {
                throw abort(new VardeException("Failed to read the signals of run " + runId, e));
            }
            for (FlowStore.PendingSignal pending : batch) {
                after = pending.id();
                for (Wait.Signal<?> wait : waits) {
                    if (!wait.signalName().equals(pending.name())) {
                        continue;
                    }
                    Object payload = decodeSignal(wait.signalType(), wait.signalName(), pending.payload());
                    if (accepts(wait, payload)) {
                        return new Candidate(wait, pending, payload);
                    }
                }
            }
            if (batch.size() < SIGNAL_BATCH) {
                return null;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static boolean accepts(Wait.Signal<?> wait, @Nullable Object payload) {
        return ((Predicate<@Nullable Object>) wait.predicate()).test(payload);
    }

    private @Nullable Object decodeSignal(Class<?> signalType, String signalName, CheckpointValues.Stored payload) {
        try {
            return rt.values().decode("signal '" + signalName + "'", payload,
                CheckpointValues.Declared.exact(signalType), rt.engineCodecs());
        } catch (CheckpointException e) {
            throw abort(e);
        }
    }

    // -------------------------------------------------------------------------
    // Live state
    // -------------------------------------------------------------------------

    @Override
    public <V> void publish(Class<V> stateType, @Nullable V value) {
        Objects.requireNonNull(stateType, "stateType");
        String stateName = SpecResolver.resolveName(stateType);
        enter(stateName);
        try {
            int position = ++seq;
            if (recorded(position, EventKind.STATE, stateName) != null) {
                return;
            }
            CheckpointValues.Stored state = value == null
                ? null
                : encode("publish " + stateName, value, CheckpointValues.Declared.exact(stateType));
            Instant now = rt.now();
            try {
                commit(() -> {
                    if (!rt.flowStore().fencedPublishState(runId, activation.activation(), activation.generation(),
                        branchPath, position, stateName, state, now)) {
                        throw abort(fenceLost(stateName));
                    }
                });
            } catch (SQLException e) {
                throw abort(new VardeException("Failed to record " + EventKind.STATE.describe(stateName)
                    + " of run " + runId, e));
            }
            recorded();
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Task dispatch (Flow -> Task bridge)
    // -------------------------------------------------------------------------

    @Override
    public <T> PushResult push(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return push(TaskDraft.of(topic, identifier, payload));
    }

    @Override
    public PushResult push(Class<? extends KeyTopicSpec> topic, String identifier) {
        return push(TaskDraft.of(topic, identifier));
    }

    @Override
    public <T> PushResult replace(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return push(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    @Override
    public PushResult replace(Class<? extends KeyTopicSpec> topic, String identifier) {
        return push(TaskDraft.builder(topic, identifier).replace().build());
    }

    @Override
    public <T> PushResult coalesce(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return push(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    @Override
    public PushResult coalesce(Class<? extends KeyTopicSpec> topic, String identifier) {
        return push(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    @Override
    public <T> PushResult push(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.ofInternal(topic.name(), topic.payloadType(), identifier, payload));
    }

    @Override
    public PushResult push(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.ofInternal(topic.name(), topic.payloadType(), identifier, null));
    }

    @Override
    public <T> PushResult replace(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload).replace().build());
    }

    @Override
    public PushResult replace(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).replace().build());
    }

    @Override
    public <T> PushResult coalesce(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload).coalesce().build());
    }

    @Override
    public PushResult coalesce(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).coalesce().build());
    }

    @Override
    public <T> PushResult push(TaskDraft<T> draft) {
        Objects.requireNonNull(draft, "draft");
        String stepName = "push:" + draft.topicName();
        enter(stepName);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.TRANSACT, stepName);
            if (recorded != null) {
                return parsePushResult(text(recorded), position, stepName);
            }
            Varde varde = rt.varde();
            if (varde == null) {
                throw new IllegalStateException("VardeFlows is not bound to a Varde engine");
            }
            long started = System.nanoTime();
            Instant now = rt.now();
            FlowStore store = rt.flowStore();
            PushResult result;
            Varde.Pusher pusher;
            try (Connection conn = store.dataSource().getConnection()) {
                boolean autoCommit = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    if (!store.fence(conn, runId, activation.activation(), now)) {
                        conn.rollback();
                        throw abort(fenceLost(stepName));
                    }
                    pusher = varde.on(conn);
                    result = pusher.push(draft);
                    CheckpointValues.Stored stored = textValue(PushResult.class,
                        result.taskId() + ":" + result.status().name());
                    store.insertEvent(conn, runId, activation.generation(), branchPath, position, EventKind.TRANSACT,
                        stepName, stored, elapsedMs(started), now);
                    commit(conn::commit);
                } catch (Throwable t) {
                    rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    FlowStore.restoreAutoCommit(conn, autoCommit);
                }
            } catch (SQLException e) {
                throw abort(new VardeException("Failed to push task to topic '" + draft.topicName()
                    + "' from run " + runId, e));
            }
            pusher.afterCommit();
            recorded();
            return result;
        } finally {
            exit();
        }
    }

    private PushResult parsePushResult(String text, int position, String stepName) {
        int sep = text.indexOf(':');
        if (sep <= 0 || sep == text.length() - 1) {
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' has an unreadable PushResult for '" + stepName + "' at position " + position + ": '" + text + "'"));
        }
        try {
            long taskId = Long.parseLong(text.substring(0, sep));
            PushResult.Status status = PushResult.Status.valueOf(text.substring(sep + 1));
            return new PushResult(taskId, status);
        } catch (IllegalArgumentException e) {
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' has an unreadable PushResult for '" + stepName + "' at position " + position + ": '" + text + "'"));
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
        FlowStore.Event event = peekRecorded(position, kind, name);
        if (event == null && replayOnly) {
            throw abort(ActivationExit.replayStopped());
        }
        return event;
    }

    /** Checks an existing journal entry without stopping replay-only mode when absent. */
    private FlowStore.@Nullable Event peekRecorded(int position, EventKind kind, String name) {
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

    /** A journal entry to record. */
    private record NewEntry(int seq, EventKind kind, String name, short status, CheckpointValues.Stored value,
                            @Nullable FlowError error, long durationMs) {
        NewEntry(int seq, EventKind kind, String name, CheckpointValues.Stored value, long durationMs) {
            this(seq, kind, name, (short) 0, value, null, durationMs);
        }
    }

    /** Records a new entry in a fenced transaction, with {@code extra} SQL committed together with it. */
    private void record(int position, EventKind kind, String name, CheckpointValues.Stored value, long durationMs,
                        @Nullable SqlAction extra) {
        record(List.of(new NewEntry(position, kind, name, value, durationMs)), extra);
    }

    /** Records new entries in one fenced transaction, with {@code extra} SQL committed together with them. */
    private void record(List<NewEntry> entries, @Nullable SqlAction extra) {
        record(branchPath, entries, extra);
    }

    private void record(String branch, List<NewEntry> entries, @Nullable SqlAction extra) {
        FlowStore store = rt.flowStore();
        Instant now = rt.now();
        NewEntry first = entries.getFirst();
        try {
            if (extra == null && entries.size() == 1) {
                commit(() -> {
                    if (!store.fencedInsertEvent(runId, activation.activation(), activation.generation(), branch,
                        first.seq(), first.kind(), first.name(), first.status(), first.value(), first.error(),
                        first.durationMs(), now)) {
                        throw abort(fenceLost(first.name()));
                    }
                });
            } else {
                recordInTransaction(branch, entries, extra, now);
            }
        } catch (SQLException e) {
            throw abort(new VardeException("Failed to record " + first.kind().describe(first.name()) + " of run "
                + runId, e));
        }
        recorded();
    }

    private void recordInTransaction(String branch, List<NewEntry> entries, @Nullable SqlAction extra, Instant now)
        throws SQLException {
        FlowStore store = rt.flowStore();
        try (Connection conn = store.dataSource().getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                if (!store.fence(conn, runId, activation.activation(), now)) {
                    throw abort(fenceLost(entries.getFirst().name()));
                }
                if (extra != null) {
                    extra.run(conn);
                }
                for (NewEntry entry : entries) {
                    store.insertEvent(conn, runId, activation.generation(), branch, entry.seq(), entry.kind(),
                        entry.name(), entry.status(), entry.value(), entry.error(), entry.durationMs(), now);
                }
                commit(conn::commit);
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                FlowStore.restoreAutoCommit(conn, autoCommit);
            }
        }
    }

    /** A write that commits journal entries. */
    @FunctionalInterface
    private interface JournalWrite {
        void run() throws SQLException;
    }

    /**
     * Commits journal entries unless this branch was abandoned. Once {@link #awaitCommits} returns, nothing an
     * abandoned branch does can reach the journal any more.
     */
    private void commit(JournalWrite write) throws SQLException {
        commits.readLock().lock();
        try {
            checkAbandoned();
            write.run();
        } finally {
            commits.readLock().unlock();
        }
    }

    /** Waits for the commits in flight; does not keep the lock, which one of them may need before it can end. */
    @SuppressWarnings("LockNotBeforeTry")
    private void awaitCommits() {
        commits.writeLock().lock();
        commits.writeLock().unlock();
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

    /** Generations after the first are in the key, since each one starts over at position 1. */
    private String idempotencyKey(int position) {
        return def.name() + "/" + runId
            + (activation.generation() == 0 ? "" : "/g" + activation.generation())
            + (branchPath.isEmpty() ? "" : "/" + branchPath)
            + "/" + position;
    }

    private String childBranchPath(int position, int branchIndex) {
        return branchPath.isEmpty()
            ? position + "/" + branchIndex
            : branchPath + "/" + position + "/" + branchIndex;
    }

    // -------------------------------------------------------------------------
    // Parallel execution (fan-out / fan-in)
    // -------------------------------------------------------------------------

    @Override
    public <T> List<T> all(List<ThrowingFunction<Flow, T>> branches) throws Exception {
        Objects.requireNonNull(branches, "branches");
        return runParallelAll("all", branches, Math.max(1, branches.size()));
    }

    @Override
    public <A, B> List<B> mapParallel(List<A> items, int maxConcurrency, ThrowingBiFunction<Flow, A, B> mapper)
        throws Exception {
        Objects.requireNonNull(items, "items");
        Objects.requireNonNull(mapper, "mapper");
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be >= 1");
        }
        List<ThrowingFunction<Flow, B>> branches = new ArrayList<>(items.size());
        for (A item : items) {
            branches.add(branchFlow -> mapper.apply(branchFlow, item));
        }
        return runParallelAll("mapParallel", branches, maxConcurrency);
    }

    private record BranchOutcome<T>(@Nullable T value, @Nullable Throwable error) {}

    private record RunningBranch<T>(FlowContext flow, FutureTask<BranchOutcome<T>> result) {}

    private static <T> RunningBranch<T> start(FlowContext flow, Callable<BranchOutcome<T>> branch) {
        FutureTask<BranchOutcome<T>> result = new FutureTask<>(branch);
        Thread.ofVirtual().name("varde-flow-branch-" + flow.branchPath).start(result);
        return new RunningBranch<>(flow, result);
    }

    /** Abandons and interrupts the branches that still run, without waiting for them. */
    private static <T> void stop(List<RunningBranch<T>> branches) {
        for (RunningBranch<T> branch : branches) {
            branch.flow().abandoned = true;
        }
        for (RunningBranch<T> branch : branches) {
            branch.result().cancel(true);
        }
    }

    private static <T> void requireBranches(List<ThrowingFunction<Flow, T>> branches) {
        for (int i = 0; i < branches.size(); i++) {
            Objects.requireNonNull(branches.get(i), "branch[" + i + "]");
        }
    }

    private <T> List<T> runParallelAll(String name, List<ThrowingFunction<Flow, T>> branches, int maxConcurrency)
        throws Exception {
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = peekRecorded(position, EventKind.PARALLEL, name);
            int count = branches.size();
            if (recorded != null) {
                int expected = parseIntMarker(recorded, name, position);
                if (expected != count) {
                    throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                        + "' recorded parallel block '" + name + "' with " + expected + " branch(es) at position "
                        + position + ", but now has " + count));
                }
            }
            if (count == 0) {
                if (recorded == null) {
                    if (replayOnly) {
                        throw abort(ActivationExit.replayStopped());
                    }
                    record(position, EventKind.PARALLEL, name, textValue(Integer.class, "0"), 0, null);
                }
                return List.of();
            }
            requireBranches(branches);

            Semaphore permits = new Semaphore(Math.min(maxConcurrency, count));
            List<RunningBranch<T>> running = new ArrayList<>(count);
            List<BranchOutcome<T>> outcomes = new ArrayList<>(count);
            try {
                for (int i = 0; i < count; i++) {
                    ThrowingFunction<Flow, T> branch = branches.get(i);
                    FlowContext sub = branch(childBranchPath(position, i));
                    running.add(start(sub, () -> {
                        permits.acquire();
                        try {
                            return sub.runBranch(branch);
                        } finally {
                            permits.release();
                        }
                    }));
                }
                for (RunningBranch<T> branch : running) {
                    outcomes.add(branch.result().get());
                }
            } finally {
                stop(running);
            }
            for (RunningBranch<T> branch : running) {
                compensations.addAll(branch.flow().compensations);
            }
            throwBranchFailure(outcomes, false);

            if (recorded == null) {
                if (replayOnly) {
                    throw abort(ActivationExit.replayStopped());
                }
                record(position, EventKind.PARALLEL, name, textValue(Integer.class, String.valueOf(count)), 0, null);
            }
            List<T> results = new ArrayList<>(count);
            for (BranchOutcome<T> outcome : outcomes) {
                results.add(outcome.value());
            }
            return Collections.unmodifiableList(results);
        } finally {
            exit();
        }
    }

    /**
     * Ends the block as its branches did, if any of them did not succeed. A failure and a parked branch can meet: for
     * {@code race} the run parks, since the parked branch may still win; otherwise the failure counts.
     */
    private <T> void throwBranchFailure(List<BranchOutcome<T>> outcomes, boolean race) throws Exception {
        RuntimeException fatal = null;
        ActivationExit crash = null;
        ActivationExit replayStop = race && replayOnly ? ActivationExit.replayStopped() : null;
        Exception failure = null;
        boolean parked = false;
        Duration wakeAfter = null;
        for (BranchOutcome<T> outcome : outcomes) {
            switch (outcome.error()) {
                case null -> { }
                case FenceLostException lost -> fatal = fatal == null ? lost : fatal;
                case CheckpointException code -> fatal = fatal == null ? code : fatal;
                case ActivationExit exit when exit.isCrash() -> crash = exit;
                case ActivationExit exit when exit.isReplayStopped() -> replayStop = exit;
                case ActivationExit exit -> {
                    parked = true;
                    wakeAfter = earliest(wakeAfter, exit.wakeAfter());
                }
                case Exception e -> failure = failure == null ? e : failure;
                case Error e -> throw e;
                default -> throw new IllegalStateException("Unexpected branch error", outcome.error());
            }
        }
        if (fatal != null) {
            throw abort(fatal);
        }
        if (crash != null) {
            throw abort(crash);
        }
        if (replayStop != null) {
            throw abort(replayStop);
        }
        if (failure != null && !(race && parked)) {
            throw failure;
        }
        if (parked) {
            throw abort(ActivationExit.park(wakeAfter));
        }
    }

    @Override
    public <T> @Nullable T race(List<ThrowingFunction<Flow, T>> branches) throws Exception {
        Objects.requireNonNull(branches, "branches");
        if (branches.isEmpty()) {
            throw new IllegalArgumentException("race requires at least one branch");
        }
        String name = "race";
        enter(name);
        try {
            int position = ++seq;
            FlowStore.Event recorded = peekRecorded(position, EventKind.PARALLEL, name);
            if (recorded != null) {
                int winnerIdx = parseIntMarker(recorded, name, position);
                if (winnerIdx < 0 || winnerIdx >= branches.size()) {
                    throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                        + "' recorded race winner " + winnerIdx + " at position " + position + ", but only "
                        + branches.size() + " branch(es) exist"));
                }
                FlowContext sub = branch(childBranchPath(position, winnerIdx));
                BranchOutcome<T> outcome = sub.runBranch(branches.get(winnerIdx));
                addRaceCompensations(position, branches, winnerIdx, sub);
                if (outcome.error() != null) {
                    rethrowBranchError(outcome.error());
                }
                return outcome.value();
            }
            requireBranches(branches);

            record Finished<T>(int index, BranchOutcome<T> outcome) {}
            BlockingQueue<Finished<T>> finished = new LinkedBlockingQueue<>();
            List<RunningBranch<T>> running = new ArrayList<>(branches.size());
            List<BranchOutcome<T>> outcomes = new ArrayList<>(branches.size());
            Finished<T> winner = null;
            try {
                for (int i = 0; i < branches.size(); i++) {
                    int index = i;
                    FlowContext sub = branch(childBranchPath(position, index));
                    running.add(start(sub, () -> {
                        BranchOutcome<T> outcome = sub.runBranch(branches.get(index));
                        finished.add(new Finished<>(index, outcome));
                        return outcome;
                    }));
                }
                while (winner == null && outcomes.size() < running.size()) {
                    Finished<T> next = finished.take();
                    outcomes.add(next.outcome());
                    if (next.outcome().error() == null && !replayOnly) {
                        winner = next;
                    }
                }
            } finally {
                stop(running);
            }

            if (winner != null) {
                addRaceCompensations(position, branches, winner.index(), running.get(winner.index()).flow());
                record(position, EventKind.PARALLEL, name, textValue(Integer.class, String.valueOf(winner.index())),
                    0, null);
                return winner.outcome().value();
            }
            for (RunningBranch<T> branch : running) {
                compensations.addAll(branch.flow().compensations);
            }
            throwBranchFailure(outcomes, true);
            throw new IllegalStateException("race ended without a winner or error");
        } finally {
            exit();
        }
    }

    /** In branch order whoever won, so that every replay compensates in the same order. */
    private <T> void addRaceCompensations(int position, List<ThrowingFunction<Flow, T>> branches, int winner,
                                          FlowContext winnerFlow) {
        for (int i = 0; i < branches.size(); i++) {
            if (i == winner) {
                compensations.addAll(winnerFlow.compensations);
            } else {
                compensations.add(new LosingBranch(childBranchPath(position, i), branches.get(i)));
            }
        }
    }

    private void rethrowBranchError(Throwable err) throws Exception {
        switch (err) {
            case ActivationExit exit -> throw abort(exit);
            case FenceLostException fl -> throw abort(fl);
            case CheckpointException cp -> throw abort(cp);
            case Exception ex -> throw ex;
            case Error e -> throw e;
            default -> throw new IllegalStateException("Unexpected branch error", err);
        }
    }

    // -------------------------------------------------------------------------
    // Child workflows
    // -------------------------------------------------------------------------

    @Override
    public <I, O> ChildHandle<O> startChild(Workflow<I, O> child, @Nullable I input, ChildOptions options) {
        Objects.requireNonNull(child, "child");
        return startChildDescriptor(child.descriptor(), input, options);
    }

    @Override
    public <I, O> ChildHandle<O> startChild(Class<? extends WorkflowSpec<I, O>> child, @Nullable I input, ChildOptions options) {
        return startChildDescriptor(WorkflowDescriptor.resolve(child), input, options);
    }

    private <I, O> ChildHandle<O> startChildDescriptor(WorkflowDescriptor<I, O> child, @Nullable I input, ChildOptions options) {
        Objects.requireNonNull(child, "child");
        Objects.requireNonNull(options, "options");
        String stepName = "child:" + child.name();
        enter(stepName);
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.CHILD_START, stepName);
            if (recorded != null) {
                return parseChildHandle(text(recorded), child, position, stepName);
            }
            WorkflowDefinition<?, ?> childDef = rt.definition(child.name());
            if (childDef == null) {
                throw new IllegalArgumentException("Child workflow '" + child.name() + "' is not registered");
            }
            if (!childDef.descriptor().equals(child)) {
                throw new IllegalArgumentException("Child workflow '" + child.name() + "' is registered as "
                    + childDef.descriptor() + ", not " + child);
            }
            Varde varde = rt.varde();
            if (varde == null) {
                throw new IllegalStateException("VardeFlows is not bound to a Varde engine");
            }
            String businessKey = options.businessKey() != null
                ? options.businessKey()
                : runId + ":" + (activation.generation() == 0 ? "" : "g" + activation.generation() + ":")
                    + branchPath + ":" + position;
            StartOptions startOpts = options.startOptions();
            KeyUniqueness uniqueness = startOpts.keyUniqueness() != null
                ? startOpts.keyUniqueness()
                : childDef.options().keyUniqueness();
            short uniquenessMode = switch (uniqueness) {
                case KeyUniqueness.Forever _ -> 0;
                case KeyUniqueness.WhileOpen _ -> 1;
                case KeyUniqueness.ForDuration _ -> 2;
            };
            Long windowMs = uniqueness instanceof KeyUniqueness.ForDuration(Duration w) ? w.toMillis() : null;
            CheckpointValues.Stored encodedInput = encode("input of child workflow '" + child.name() + "'", input,
                CheckpointValues.Declared.exact(child.inputType().type()));

            long started = System.nanoTime();
            FlowStore store = rt.flowStore();
            UUID actualChildId = null;
            Varde.Pusher pusher = null;
            boolean pushed = false;
            try (Connection conn = store.dataSource().getConnection()) {
                boolean autoCommit = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    Instant now = rt.now();
                    if (!store.fence(conn, runId, activation.activation(), now)) {
                        conn.rollback();
                        throw abort(fenceLost(stepName));
                    }
                    for (int attempt = 0; attempt < 3 && actualChildId == null; attempt++) {
                        UUID existing = store.findClaimingRun(conn, childDef.name(), businessKey, now);
                        if (existing != null) {
                            actualChildId = existing;
                            break;
                        }
                        UUID candidateId = UUID.randomUUID();
                        FlowStore.NewChildRun newChild = new FlowStore.NewChildRun(
                            candidateId, childDef.name(), businessKey, uniquenessMode, windowMs,
                            childDef.options().version(), runId, branchPath, position,
                            options.onParentCancel().code(), encodedInput, now);
                        if (store.insertChildRun(conn, newChild)) {
                            actualChildId = candidateId;
                            pusher = varde.on(conn);
                            TaskDraft.Builder<String> driver = childDef.wakeUp(candidateId);
                            if (startOpts.delay() != null) {
                                driver.delay(startOpts.delay());
                            } else if (startOpts.runAt() != null) {
                                driver.runAt(startOpts.runAt());
                            }
                            pusher.push(driver.build());
                            pushed = true;
                        }
                    }
                    if (actualChildId == null) {
                        throw new VardeException("Could not start or find child workflow '" + child.name()
                            + "' for key '" + businessKey + "'");
                    }
                    CheckpointValues.Stored eventValue = textValue(ChildHandle.class,
                        actualChildId + "|" + businessKey);
                    store.insertEvent(conn, runId, activation.generation(), branchPath, position, EventKind.CHILD_START,
                        stepName, eventValue, elapsedMs(started), now);
                    commit(conn::commit);
                } catch (Throwable t) {
                    rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    FlowStore.restoreAutoCommit(conn, autoCommit);
                }
            } catch (SQLException e) {
                throw abort(new VardeException("Failed to start child workflow '" + child.name()
                    + "' from run " + runId, e));
            }
            if (pushed && pusher != null) {
                pusher.afterCommit();
            }
            recorded();
            return new ChildHandle<>(actualChildId, child, businessKey);
        } finally {
            exit();
        }
    }

    @Override
    public <O> RunOutcome<O> awaitChildOutcome(ChildHandle<O> child) {
        Objects.requireNonNull(child, "child");
        String stepName = child.runId().toString();
        enter("awaitChild:" + child.workflowName());
        try {
            int position = ++seq;
            FlowStore.Event recorded = recorded(position, EventKind.CHILD_DONE, stepName);
            if (recorded != null) {
                return decodeChildDone(child, recorded);
            }
            ChildPoll<O> poll = pollChild(child);
            ChildDone<O> done = poll.done();
            if (done == null) {
                throw abort(ActivationExit.park(poll.wakesThisRun() ? null : FOREIGN_CHILD_POLL));
            }
            record(List.of(childDoneEntry(position, child, done)), null);
            return done.outcome();
        } finally {
            exit();
        }
    }

    @Override
    public <O> @Nullable O awaitChild(ChildHandle<O> child) {
        RunOutcome<O> outcome = awaitChildOutcome(child);
        return switch (outcome) {
            case RunOutcome.Completed<O> completed -> completed.output();
            case RunOutcome.Failed<O> failed -> throw new FlowFailedException(
                "Child workflow '" + child.workflowName() + "' (" + child.runId() + ") failed: " + failed.error(),
                failed);
            case RunOutcome.Cancelled<O> cancelled -> throw new FlowFailedException(
                "Child workflow '" + child.workflowName() + "' (" + child.runId() + ") was cancelled"
                    + (cancelled.reason() != null ? ": " + cancelled.reason() : ""),
                cancelled);
            case RunOutcome.Terminated<O> terminated -> throw new FlowFailedException(
                "Child workflow '" + child.workflowName() + "' (" + child.runId() + ") was terminated",
                terminated);
        };
    }

    private record ChildDone<O>(RunOutcome<O> outcome, FlowStore.Result raw) {}

    /**
     * {@code wakesThisRun} is false for a child with a business key that already named a run when this one started it:
     * that run wakes its own parent, if it has one, so this run has to look again by itself.
     */
    private record ChildPoll<O>(@Nullable ChildDone<O> done, boolean wakesThisRun) {}

    @SuppressWarnings({"unchecked", "NullAway"})
    private <O> ChildPoll<O> pollChild(ChildHandle<O> child) {
        FlowStore.Result raw;
        try {
            raw = rt.flowStore().readResult(child.runId());
        } catch (SQLException e) {
            throw abort(new VardeException("Failed to read child run " + child.runId(), e));
        }
        if (raw == null) {
            throw abort(new VardeException("Child run " + child.runId() + " of workflow '" + child.workflowName()
                + "' no longer exists, so run " + runId + " cannot learn how it ended"));
        }
        if (!raw.status().isTerminal()) {
            return new ChildPoll<>(null, runId.equals(raw.parentRunId()));
        }
        RunOutcome<O> outcome = switch (raw.status()) {
            case COMPLETED -> {
                O value;
                if (raw.outputContentType() == null || CheckpointValues.VOID.equals(raw.outputContentType())) {
                    value = null;
                } else {
                    CheckpointValues.Stored stored = new CheckpointValues.Stored(null, raw.outputContentType(),
                        raw.output() != null ? raw.output() : new byte[0]);
                    try {
                        value = (O) rt.values().decode("output of child workflow '" + child.workflowName() + "'",
                            stored, CheckpointValues.Declared.exact(child.outputType().type()), rt.engineCodecs());
                    } catch (CheckpointException e) {
                        throw abort(e);
                    }
                }
                yield new RunOutcome.Completed<>(value);
            }
            case FAILED -> new RunOutcome.Failed<>(raw.error() != null
                ? raw.error() : new FlowError("unknown", "Child workflow failed", ""));
            case CANCELLED -> new RunOutcome.Cancelled<>(raw.cancelReason());
            case TERMINATED -> new RunOutcome.Terminated<>(raw.cancelReason());
            default -> throw new IllegalStateException("Non-terminal child status: " + raw.status());
        };
        return new ChildPoll<>(new ChildDone<>(outcome, raw), true);
    }

    private NewEntry childDoneEntry(int position, ChildHandle<?> child, ChildDone<?> done) {
        FlowStore.Result raw = done.raw();
        return switch (raw.status()) {
            case COMPLETED -> {
                CheckpointValues.Stored stored = raw.outputContentType() == null
                    ? CheckpointValues.voidResult()
                    : new CheckpointValues.Stored(null, raw.outputContentType(),
                        raw.output() != null ? raw.output() : new byte[0]);
                yield new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 0, stored, null, 0);
            }
            case FAILED -> new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 1,
                CheckpointValues.voidResult(), raw.error(), 0);
            case CANCELLED -> new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 2,
                new CheckpointValues.Stored("CANCELLED", TEXT,
                    raw.cancelReason() != null ? raw.cancelReason().getBytes(StandardCharsets.UTF_8) : new byte[0]),
                null, 0);
            case TERMINATED -> new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 2,
                new CheckpointValues.Stored("TERMINATED", TEXT,
                    raw.cancelReason() != null ? raw.cancelReason().getBytes(StandardCharsets.UTF_8) : new byte[0]),
                null, 0);
            default -> throw new IllegalStateException("Non-terminal child status: " + raw.status());
        };
    }

    @SuppressWarnings({"unchecked", "NullAway"})
    private <O> RunOutcome<O> decodeChildDone(ChildHandle<O> child, FlowStore.Event event) {
        return switch (event.status()) {
            case 0 -> {
                O value;
                if (CheckpointValues.VOID.equals(event.value().contentType())) {
                    value = null;
                } else {
                    try {
                        value = (O) rt.values().decode("output of child workflow '" + child.workflowName() + "'",
                            event.value(), CheckpointValues.Declared.exact(child.outputType().type()),
                            rt.engineCodecs());
                    } catch (CheckpointException e) {
                        throw abort(e);
                    }
                }
                yield new RunOutcome.Completed<>(value);
            }
            case 1 -> new RunOutcome.Failed<>(event.error() != null
                ? event.error() : new FlowError("unknown", "Child workflow failed", ""));
            case 2 -> {
                String reason = event.value().payload().length == 0
                    ? null
                    : new String(event.value().payload(), StandardCharsets.UTF_8);
                if ("CANCELLED".equals(event.value().valueType())) {
                    yield new RunOutcome.Cancelled<>(reason);
                }
                yield new RunOutcome.Terminated<>(reason);
            }
            default -> throw abort(new NonDeterminismException("Unknown CHILD_DONE status " + event.status()
                + " at position " + event.seq()));
        };
    }

    private <O> ChildHandle<O> parseChildHandle(String text, WorkflowDescriptor<?, O> child, int position, String stepName) {
        int sep = text.indexOf('|');
        if (sep <= 0 || sep == text.length() - 1) {
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' has an unreadable ChildHandle for '" + stepName + "' at position " + position + ": '" + text + "'"));
        }
        try {
            UUID childId = UUID.fromString(text.substring(0, sep));
            String businessKey = text.substring(sep + 1);
            return new ChildHandle<>(childId, child, businessKey);
        } catch (IllegalArgumentException e) {
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' has an unreadable ChildHandle for '" + stepName + "' at position " + position + ": '" + text + "'"));
        }
    }

    // -------------------------------------------------------------------------
    // Compensations (sagas)
    // -------------------------------------------------------------------------

    @Override
    public void compensate(String name, ThrowingRunnable action) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(action, "action");
        if (name.isEmpty()) {
            throw new IllegalArgumentException("Compensation name must not be empty");
        }
        enter("compensate");
        try {
            String ordinal = String.valueOf(++registeredCompensations);
            compensations.add(new Compensation(branchPath.isEmpty() ? ordinal : branchPath + ":" + ordinal, name,
                action));
        } finally {
            exit();
        }
    }

    @Override
    public void continueAsNew(@Nullable Object nextInput) {
        if (!branchPath.isEmpty()) {
            throw new IllegalStateException("continueAsNew cannot be called inside a parallel branch");
        }
        enter("continueAsNew");
        try {
            if (replayOnly) {
                throw abort(ActivationExit.replayStopped());
            }
            verifyFullyReplayed();
            CheckpointValues.Stored stored;
            try {
                stored = rt.values().encode("continueAsNew input of workflow '" + def.name() + "'", nextInput,
                    CheckpointValues.Declared.exact(def.inputType().type()), rt.engineCodecs());
            } catch (CheckpointException e) {
                throw abort(e);
            }
            throw abort(ActivationExit.continueAsNew(stored));
        } finally {
            exit();
        }
    }

    boolean hasCompensations() throws Exception {
        return !resolveCompensations().isEmpty();
    }

    /**
     * Runs all registered compensations in LIFO order, journaling each in {@code branch_path = "comp"} under its id,
     * so retries and revivals skip already-completed compensations.
     */
    void runCompensations() throws Exception {
        Set<String> completed = new HashSet<>();
        int last = 0;
        for (FlowStore.Event event : allJournals.getOrDefault(COMP_BRANCH, Map.of()).values()) {
            if (event.kind() == EventKind.COMPENSATION && event.seq() > 0) {
                completed.add(text(event));
                last = Math.max(last, event.seq());
            }
        }
        for (Compensation comp : resolveCompensations().reversed()) {
            if (completed.contains(comp.id())) {
                continue;
            }
            long started = System.nanoTime();
            String key = runId + ":" + activation.generation() + ":" + COMP_BRANCH + ":" + comp.id();
            ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> FlowScope.callWithoutStaging(() -> {
                comp.action().run();
                return null;
            }));
            record(COMP_BRANCH, List.of(new NewEntry(++last, EventKind.COMPENSATION, comp.name(),
                textValue(String.class, comp.id()), elapsedMs(started))), null);
        }
    }

    /** The registered compensations, with those of the losing branches of races in place. */
    private List<Compensation> resolveCompensations() throws Exception {
        List<Compensation> resolved = resolvedCompensations;
        if (resolved == null) {
            Map<String, Map<Integer, FlowStore.Event>> journals = allJournals;
            if (!replayOnly && compensations.stream().anyMatch(LosingBranch.class::isInstance)) {
                awaitCommits();
                journals = rt.flowStore().reloadJournal(runId, activation.activation(), activation.generation());
                if (journals == null) {
                    throw abort(fenceLost("compensations"));
                }
            }
            resolved = new ArrayList<>();
            resolveCompensations(compensations, journals, resolved);
            resolvedCompensations = resolved;
        }
        return resolved;
    }

    private void resolveCompensations(List<CompensationEntry> entries,
                                      Map<String, Map<Integer, FlowStore.Event>> journals, List<Compensation> into)
        throws Exception {
        for (CompensationEntry entry : entries) {
            switch (entry) {
                case Compensation compensation -> into.add(compensation);
                case LosingBranch(String path, ThrowingFunction<Flow, ?> branch) -> {
                    FlowContext loser = new FlowContext(def, rt, hooks, task, runId, activation, path, journals, true,
                        null);
                    switch (loser.runBranch(branch).error()) {
                        case FenceLostException lost -> throw lost;
                        case CheckpointException code -> throw code;
                        case InterruptedException interrupted -> throw interrupted;
                        // it stopped at the first entry it did not record, or failed as it did before
                        case null -> { }
                        case ActivationExit _ -> { }
                        case Exception _ -> { }
                        case Error error -> throw error;
                        case Throwable other -> throw new IllegalStateException("Unexpected branch error", other);
                    }
                    resolveCompensations(loser.compensations, journals, into);
                }
            }
        }
    }

    /** Runs this context's branch on the current thread. */
    private <T> BranchOutcome<T> runBranch(ThrowingFunction<Flow, T> branch) {
        try {
            T value = FlowScope.callInFlow(this, () -> branch.apply(this));
            if (abort != null) {
                return new BranchOutcome<>(null, abort);
            }
            verifyFullyReplayed();
            return new BranchOutcome<>(value, null);
        } catch (Throwable t) {
            return new BranchOutcome<>(null, abort != null ? abort : t);
        }
    }

    private int parseIntMarker(FlowStore.Event recorded, String name, int position) {
        try {
            return Integer.parseInt(text(recorded));
        } catch (NumberFormatException e) {
            throw abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' has an unreadable marker for '" + name + "' at position " + position + ": '"
                + text(recorded) + "'"));
        }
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

    /** Throws if this branch, or one it is part of, was abandoned. */
    private void checkAbandoned() {
        for (FlowContext flow = this; flow != null; flow = flow.parent) {
            if (flow.abandoned) {
                throw abort(ActivationExit.abandoned());
            }
        }
    }

    private void enter(String name) {
        checkAbandoned();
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
}
