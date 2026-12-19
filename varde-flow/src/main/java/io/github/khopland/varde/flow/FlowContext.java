package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.flow.FlowFn.ThrowingBiFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingConsumer;
import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingRunnable;
import io.github.khopland.varde.flow.FlowFn.ThrowingSupplier;
import io.github.khopland.varde.flow.FlowJournal.NewEntry;

import org.jspecify.annotations.Nullable;

import static io.github.khopland.varde.flow.FlowJournal.elapsedMs;
import static io.github.khopland.varde.flow.FlowJournal.text;
import static io.github.khopland.varde.flow.FlowJournal.textValue;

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

    private final WorkflowDefinition<?, ?> def;
    private final FlowRuntime rt;
    private final FlowTestHooks hooks;
    private final Task<?> task;
    private final UUID runId;
    private final FlowStore.Activation activation;
    private final Map<String, Map<Integer, FlowStore.Event>> allJournals;
    private final @Nullable FlowContext parent;
    private final FlowJournal journal;
    private final FlowWaiter waiter;
    private final FlowParallel parallel;
    private final FlowChildren children;
    private final FlowCompensator compensator;
    private final AtomicBoolean busy = new AtomicBoolean();
    private final IdentityHashMap<Object, Object> proxies = new IdentityHashMap<>();

    volatile boolean abandoned;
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
        this.allJournals = allJournals;
        this.parent = parent;
        this.journal = new FlowJournal(this, def, rt, hooks, task, runId, activation, branchPath,
            allJournals.getOrDefault(branchPath, Map.of()), replayOnly,
            parent != null ? parent.journal.commits() : new ReentrantReadWriteLock());
        this.children = new FlowChildren(this, journal, rt, runId, activation);
        this.waiter = new FlowWaiter(this, journal, rt, runId, activation, children);
        this.parallel = new FlowParallel(this, journal, runId);
        this.compensator = new FlowCompensator(this, journal, rt, runId, activation);
    }

    /** The context of the branch at {@code path} of a parallel block of this context. */
    FlowContext branch(String path) {
        return new FlowContext(def, rt, hooks, task, runId, activation, path, allJournals, journal.replayOnly(), this);
    }

    /** A detached context that only replays the branch at {@code path} of {@code journals}. */
    FlowContext replayBranch(String path, Map<String, Map<Integer, FlowStore.Event>> journals) {
        return new FlowContext(def, rt, hooks, task, runId, activation, path, journals, true, null);
    }

    String branchPath() {
        return journal.branchPath();
    }

    Map<String, Map<Integer, FlowStore.Event>> allJournals() {
        return allJournals;
    }

    FlowCompensator compensator() {
        return compensator;
    }

    /** Throws if the workflow returned before replaying every journal entry (code was removed since). */
    void verifyFullyReplayed() {
        journal.verifyFullyReplayed();
    }

    /** What ended this activation early, if anything. */
    @Nullable Throwable abort() {
        return abort;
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
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.VERSION, changeId);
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
            journal.record(position, EventKind.VERSION, changeId, textValue(Integer.class, String.valueOf(maxSupported)), 0,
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
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.STEP, name);
            if (recorded != null) {
                if (recorded.status() != 0) {
                    rt.observer().onStepCompleted(def.name(), runId, name, FlowObserver.StepOutcome.FAILED, 0L);
                    FlowError err = recorded.error() != null
                        ? recorded.error()
                        : new FlowError(RuntimeException.class.getName(), "Step failed", "");
                    throw new StepFailedException(name, err);
                }
                rt.observer().onStepCompleted(def.name(), runId, name, FlowObserver.StepOutcome.REPLAYED, 0L);
                return journal.replay(recorded, declared, isVoid);
            }
            String key = journal.idempotencyKey(position);
            long started = System.nanoTime();
            Object value;
            FlowObserver observer = rt.observer();
            FlowObserver.Scope stepScope = observer.openStepScope(def.name(), runId, name);
            try {
                value = attemptStep(key, options, body);
            } catch (InterruptedException e) {
                stepScope.onError(e);
                observer.onStepCompleted(def.name(), runId, name, FlowObserver.StepOutcome.FAILED,
                    System.nanoTime() - started);
                Thread.currentThread().interrupt();
                throw e;
            } catch (Exception e) {
                stepScope.onError(e);
                observer.onStepCompleted(def.name(), runId, name, FlowObserver.StepOutcome.FAILED,
                    System.nanoTime() - started);
                if (!options.catchable()) {
                    throw e;
                }
                FlowError err = WorkflowDriver.errorOf(e);
                journal.record(List.of(new NewEntry(position, EventKind.STEP, name, (short) 1,
                    CheckpointValues.voidResult(), err, elapsedMs(started))), null);
                throw new StepFailedException(name, err, e);
            } finally {
                stepScope.close();
            }
            // Outside the retries: the step is done, so a result that cannot be recorded must not run it again.
            CheckpointValues.Stored stored = isVoid ? CheckpointValues.voidResult() : journal.encode(name, value, declared);
            journal.record(position, EventKind.STEP, name, stored, elapsedMs(started), null);
            observer.onStepCompleted(def.name(), runId, name, FlowObserver.StepOutcome.SUCCEEDED,
                System.nanoTime() - started);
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
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.TRANSACT, name);
            if (recorded != null) {
                return journal.replay(recorded, declared, isVoid);
            }
            String key = journal.idempotencyKey(position);
            long started = System.nanoTime();
            Instant now = rt.now();
            Object value = journal.inFencedTransaction(name, now, conn -> {
                Object result = ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> body.run(conn));
                CheckpointValues.Stored stored = isVoid
                    ? CheckpointValues.voidResult()
                    : journal.encode(name, result, declared);
                rt.flowStore().insertEvent(conn, runId, activation.generation(), journal.branchPath(), position,
                    EventKind.TRANSACT, name, stored, elapsedMs(started), now);
                return result;
            });
            journal.progressed();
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
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, kind, name);
            if (recorded != null) {
                return parse.apply(text(recorded));
            }
            V value = fresh.get();
            journal.record(position, kind, name, textValue(type, print.apply(value)), 0, null);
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
        waiter.timer("sleep", () -> rt.now().plus(duration));
    }

    @Override
    public void sleepUntil(Instant target) {
        Objects.requireNonNull(target, "target");
        waiter.timer("sleepUntil", () -> target);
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
        return waiter.awaitAny(waits);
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
            int position = journal.next();
            if (journal.recorded(position, EventKind.STATE, stateName) != null) {
                return;
            }
            CheckpointValues.Stored state = value == null
                ? null
                : journal.encode("publish " + stateName, value, CheckpointValues.Declared.exact(stateType));
            Instant now = rt.now();
            try {
                journal.commit(() -> {
                    if (!rt.flowStore().fencedPublishState(runId, activation.activation(), activation.generation(),
                        journal.branchPath(), position, stateName, state, now)) {
                        throw abort(journal.fenceLost(stateName));
                    }
                });
            } catch (SQLException e) {
                throw abort(new VardeException("Failed to record " + EventKind.STATE.describe(stateName)
                    + " of run " + runId, e));
            }
            journal.progressed();
        } finally {
            exit();
        }
    }

    // -------------------------------------------------------------------------
    // Task dispatch (Flow -> Task bridge)
    // -------------------------------------------------------------------------

    @Override
    public <T> PushResult push(TaskDraft<T> draft) {
        Objects.requireNonNull(draft, "draft");
        String stepName = "push:" + draft.topicName();
        enter(stepName);
        try {
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.TRANSACT, stepName);
            if (recorded != null) {
                return parsePushResult(text(recorded), position, stepName);
            }
            Varde varde = rt.varde();
            if (varde == null) {
                throw new IllegalStateException("VardeFlows is not bound to a Varde engine");
            }
            long started = System.nanoTime();
            Instant now = rt.now();
            Varde.Pusher[] pusher = new Varde.Pusher[1];
            PushResult result;
            try {
                result = journal.inFencedTransaction(stepName, now, conn -> {
                    pusher[0] = varde.on(conn);
                    PushResult pushed = pusher[0].push(draft);
                    CheckpointValues.Stored stored = textValue(PushResult.class,
                        pushed.taskId() + ":" + pushed.status().name());
                    rt.flowStore().insertEvent(conn, runId, activation.generation(), journal.branchPath(), position,
                        EventKind.TRANSACT, stepName, stored, elapsedMs(started), now);
                    return pushed;
                });
            } catch (SQLException e) {
                throw abort(new VardeException("Failed to push task to topic '" + draft.topicName()
                    + "' from run " + runId, e));
            }
            Objects.requireNonNull(pusher[0]).afterCommit();
            journal.progressed();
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

    // -------------------------------------------------------------------------
    // Parallel execution (fan-out / fan-in)
    // -------------------------------------------------------------------------

    @Override
    public <T> List<T> all(List<ThrowingFunction<Flow, T>> branches) throws Exception {
        Objects.requireNonNull(branches, "branches");
        return parallel.runParallelAll("all", branches, Math.max(1, branches.size()));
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
        return parallel.runParallelAll("mapParallel", branches, maxConcurrency);
    }

    @Override
    public <T> @Nullable T race(List<ThrowingFunction<Flow, T>> branches) throws Exception {
        return parallel.race(branches);
    }

    // -------------------------------------------------------------------------
    // Child workflows
    // -------------------------------------------------------------------------

    @Override
    public <I, O> ChildHandle<O> startChild(Workflow<I, O> child, @Nullable I input, ChildOptions options) {
        Objects.requireNonNull(child, "child");
        return children.startChildDescriptor(child.descriptor(), input, options);
    }

    @Override
    public <I, O> ChildHandle<O> startChild(Class<? extends WorkflowSpec<I, O>> child, @Nullable I input, ChildOptions options) {
        return children.startChildDescriptor(WorkflowDescriptor.resolve(child), input, options);
    }

    @Override
    public <O> RunOutcome<O> awaitChildOutcome(ChildHandle<O> child) {
        return children.awaitChildOutcome(child);
    }

    @Override
    public <O> @Nullable O awaitChild(ChildHandle<O> child) {
        return children.awaitChild(child);
    }

    // -------------------------------------------------------------------------
    // Compensations (sagas)
    // -------------------------------------------------------------------------

    @Override
    public void compensate(String name, ThrowingRunnable action) {
        compensator.compensate(name, action);
    }

    @Override
    public void continueAsNew(@Nullable Object nextInput) {
        if (!journal.branchPath().isEmpty()) {
            throw new IllegalStateException("continueAsNew cannot be called inside a parallel branch");
        }
        enter("continueAsNew");
        try {
            if (journal.replayOnly()) {
                throw abort(ActivationExit.replayStopped());
            }
            journal.verifyFullyReplayed();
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
        return compensator.hasCompensations();
    }

    /** Runs the registered compensations; see {@link FlowCompensator#runCompensations}. */
    void runCompensations() throws Exception {
        compensator.runCompensations();
    }

    /** Runs this context's branch on the current thread. */
    <T> FlowParallel.BranchOutcome<T> runBranch(ThrowingFunction<Flow, T> branch) {
        try {
            T value = FlowScope.callInFlow(this, () -> branch.apply(this));
            if (abort != null) {
                return new FlowParallel.BranchOutcome<>(null, abort);
            }
            journal.verifyFullyReplayed();
            return new FlowParallel.BranchOutcome<>(value, null);
        } catch (Throwable t) {
            return new FlowParallel.BranchOutcome<>(null, abort != null ? abort : t);
        }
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
    void checkAbandoned() {
        for (FlowContext flow = this; flow != null; flow = flow.parent) {
            if (flow.abandoned) {
                throw abort(ActivationExit.abandoned());
            }
        }
    }

    void enter(String name) {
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

    void exit() {
        busy.set(false);
    }

    <T extends Throwable> T abort(T failure) {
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


}
