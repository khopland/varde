package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.Year;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of Varde Flow: checkpointed tasks (Tier 3) and durable workflows (Tier 4).
 *
 * <p>Mirrors {@code VardeFeeds}: it implements {@code Consumer<Varde.Builder>} for one-line wiring, binds to the
 * engine when {@link Varde#start()} runs, creates its tables then (unless {@link Builder#migrateSchema(boolean)
 * migrateSchema(false)}), and stores values with the engine's {@link io.github.khopland.varde.PayloadCodecs}:
 * <pre>{@code
 * VardeFlows flows = VardeFlows.builder()
 *     .workflow(OrderFulfillment.REF, OrderFulfillment.workflow(payments, shipping))
 *     .build();
 *
 * Varde varde = Varde.builder(dataSource)
 *     .codecs(new JacksonPayloadCodecs(mapper))
 *     .configure(flows)
 *     .topic(INVOICES, TopicOptions.defaults(), flows.checkpointed((task, cp) -> {
 *         byte[] pdf = cp.use(renderer).render(task.payload().invoiceId());
 *         cp.use(mailer).sendInvoice(task.payload().email(), pdf);
 *         return Decision.success();
 *     }))
 *     .build();
 * varde.start();
 *
 * RunHandle<Receipt> run = flows.start(OrderFulfillment.REF, "order-42", request);
 * }</pre>
 *
 * <h2>Workflows</h2>
 * Each registered workflow gets a driver topic {@code flow.<name>} ({@code SINGULAR} on the run id, so a run has at
 * most one activation at a time across the cluster while different runs spread over all nodes). Starting a run inserts
 * its {@code flow_run} row and the driver task in one transaction: the caller's ({@code @Transactional} through the
 * engine's {@link TransactionBinding}, or {@link #on(Connection)}) or a new one.
 *
 * <p>Pay for what you use: without workflows, Varde Flow registers no topics, and checkpointed tasks start no threads
 * and open no {@code LISTEN} connection. A handler that never runs a step never touches the flow tables.
 *
 * <h2>Checkpoint housekeeping</h2>
 * Orphaned checkpoints (left by tasks that finished without succeeding, such as cancelled, filtered, expired or
 * discarded ones) are pruned once they are older than {@link Builder#orphanedCheckpointRetention(Duration)} and
 * their task is neither queued nor dead-lettered: opportunistically by checkpointed handlers at most once per
 * {@link Builder#checkpointPruneInterval(Duration)}, or on demand with {@link #pruneOrphanedCheckpoints()}. A revived
 * dead letter gets a new task id and adopts the dead letter's checkpoints when it runs its first step, so keep the
 * retention longer than a revived task may wait in the queue.
 */
public final class VardeFlows implements Consumer<Varde.Builder>, AutoCloseable {

    static final Duration DEFAULT_ORPHAN_RETENTION = Duration.ofDays(7);
    static final Duration DEFAULT_PRUNE_INTERVAL = Duration.ofHours(1);
    static final Duration DEFAULT_RUN_PRUNE_INTERVAL = Duration.ofHours(1);
    private static final int PRUNE_BATCH = 1_000;

    private static final Logger log = LoggerFactory.getLogger(VardeFlows.class);

    private final boolean migrateSchema;
    private final CheckpointValues values;
    private final CheckpointCodecs checkpointCodecs;
    private final Duration orphanRetention;
    private final Duration pruneInterval;
    private final Duration runPruneInterval;

    private final ReentrantLock workflowLock = new ReentrantLock();
    private final Map<String, WorkflowDefinition<?, ?>> workflows = new ConcurrentHashMap<>();
    private final Map<String, WorkflowDefinition<?, ?>> pendingMounts = new LinkedHashMap<>();
    private final List<Runnable> startListeners = new CopyOnWriteArrayList<>();
    private final FlowTestHooks testHooks = new FlowTestHooks();

    private volatile boolean configuredOnBuilder;
    private volatile @Nullable FlowRuntime runtime;
    private final AtomicReference<Instant> nextPrune = new AtomicReference<>(Instant.MIN);
    private final AtomicReference<Instant> nextRunPrune = new AtomicReference<>(Instant.MIN);

    private VardeFlows(Builder builder) {
        this.migrateSchema = builder.migrateSchema;
        this.workflows.putAll(builder.workflows);
        this.values = new CheckpointValues(builder.typeAliases);
        this.checkpointCodecs = builder.checkpointCodecs;
        this.orphanRetention = builder.orphanRetention;
        this.pruneInterval = builder.pruneInterval;
        this.runPruneInterval = builder.runPruneInterval;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Registers Varde Flow's lifecycle extension on {@code builder}; use via {@code Varde.builder(ds).configure(flows)}. */
    @Override
    public void accept(Varde.Builder builder) {
        configure(builder);
    }

    /**
     * Registers Varde Flow's lifecycle extension on {@code builder}, and a driver topic {@code flow.<name>} for each
     * registered workflow. Checkpointed tasks need nothing else: without workflows no topics, threads or listeners are
     * added.
     */
    public Varde.Builder configure(Varde.Builder builder) {
        Objects.requireNonNull(builder, "builder");
        builder.extension(new LifecycleExtension());
        workflowLock.lock();
        try {
            configuredOnBuilder = true;
            for (WorkflowDefinition<?, ?> def : workflows.values()) {
                registerDriver(builder, def);
            }
            pendingMounts.clear();
        } finally {
            workflowLock.unlock();
        }
        return builder;
    }

    private <I, O> void registerDriver(Varde.Builder builder, WorkflowDefinition<I, O> def) {
        builder.topic(def.topic(), def.topicOptions(),
            new WorkflowDriver<>(def, this::requireRuntime, testHooks, this::maybePruneRuns));
    }

    private <I, O> Varde.TopicRegistration<String> driverRegistration(WorkflowDefinition<I, O> def) {
        return Varde.TopicRegistration.of(def.topic(), def.topicOptions(),
            new WorkflowDriver<>(def, this::requireRuntime, testHooks, this::maybePruneRuns));
    }

    // -------------------------------------------------------------------------
    // Executable workflow handles and families
    // -------------------------------------------------------------------------

    /**
     * Returns a lightweight executable {@link Workflow} handle without requiring a handler up front.
     * Mount the workflow handler separately via {@link Workflow#handle(WorkflowHandler)}.
     */
    public <I, O> Workflow<I, O> workflow(String name, Class<I> inputType, Class<O> outputType) {
        return workflow(WorkflowRef.of(name, inputType, outputType), WorkflowOptions.defaults());
    }

    /** Returns a lightweight executable {@link Workflow} handle using {@link TypeRef}s. */
    public <I, O> Workflow<I, O> workflow(String name, TypeRef<I> inputType, TypeRef<O> outputType) {
        return workflow(WorkflowRef.of(name, inputType, outputType), WorkflowOptions.defaults());
    }

    /** Returns a lightweight executable {@link Workflow} handle for an existing {@link WorkflowRef}. */
    public <I, O> Workflow<I, O> workflow(WorkflowRef<I, O> ref) {
        return workflow(ref, WorkflowOptions.defaults());
    }

    /** Returns a lightweight executable {@link Workflow} handle with default {@link WorkflowOptions}. */
    public <I, O> Workflow<I, O> workflow(String name, Class<I> inputType, Class<O> outputType,
                                          WorkflowOptions options) {
        return workflow(WorkflowRef.of(name, inputType, outputType), options);
    }

    /** Returns a lightweight executable {@link Workflow} handle with default {@link WorkflowOptions}. */
    public <I, O> Workflow<I, O> workflow(String name, TypeRef<I> inputType, TypeRef<O> outputType,
                                          WorkflowOptions options) {
        return workflow(WorkflowRef.of(name, inputType, outputType), options);
    }

    /** Returns a lightweight executable {@link Workflow} handle for {@code ref} with default {@link WorkflowOptions}. */
    public <I, O> Workflow<I, O> workflow(WorkflowRef<I, O> ref, WorkflowOptions options) {
        return new Workflow<>(this, Objects.requireNonNull(ref, "ref"), Objects.requireNonNull(options, "options"));
    }

    /** Returns a lightweight executable {@link Workflow} handle for a workflow without a return value. */
    public <I> Workflow<I, Void> voidWorkflow(String name, Class<I> inputType) {
        return workflow(WorkflowRef.ofVoid(name, inputType), WorkflowOptions.defaults());
    }

    /** Returns a lightweight executable {@link Workflow} handle for a workflow without a return value. */
    public <I> Workflow<I, Void> voidWorkflow(String name, Class<I> inputType, WorkflowOptions options) {
        return workflow(WorkflowRef.ofVoid(name, inputType), options);
    }

    /** Returns a handle for a dynamic family of typed workflows keyed by {@code keyType}. */
    public <K, I, O> WorkflowFamily<K, I, O> workflowFamily(
        String familyName,
        Class<K> keyType,
        Class<I> inputType,
        Class<O> outputType
    ) {
        return workflowFamily(familyName, keyType, TypeRef.of(inputType), TypeRef.of(outputType));
    }

    /** Returns a handle for a dynamic family of typed workflows keyed by {@code keyType}. */
    public <K, I, O> WorkflowFamily<K, I, O> workflowFamily(
        String familyName,
        Class<K> keyType,
        TypeRef<I> inputType,
        TypeRef<O> outputType
    ) {
        return new WorkflowFamily<>(this, familyName, keyType, inputType, outputType);
    }

    /** Convenience shortcut for a {@link Year}-keyed workflow family named {@code <familyName>-<year>}. */
    public <I, O> WorkflowFamily<Year, I, O> yearlyWorkflow(
        String familyName,
        Class<I> inputType,
        Class<O> outputType
    ) {
        return workflowFamily(familyName, Year.class, inputType, outputType);
    }

    /** Convenience shortcut for a {@link Year}-keyed workflow family named {@code <familyName>-<year>}. */
    public <I, O> WorkflowFamily<Year, I, O> yearlyWorkflow(
        String familyName,
        TypeRef<I> inputType,
        TypeRef<O> outputType
    ) {
        return workflowFamily(familyName, Year.class, inputType, outputType);
    }

    <I, O> void mountWorkflow(WorkflowDefinition<I, O> def) {
        Objects.requireNonNull(def, "def");
        workflowLock.lock();
        try {
            if (workflows.containsKey(def.name())) {
                throw new IllegalArgumentException("Workflow '" + def.name() + "' is already registered");
            }
            FlowRuntime rt = runtime;
            Varde varde = rt != null ? rt.varde() : null;
            if (varde != null && varde.isLifecycleActive()) {
                workflows.put(def.name(), def);
                try {
                    varde.mountTopic(driverRegistration(def));
                } catch (RuntimeException | Error t) {
                    workflows.remove(def.name(), def);
                    throw t;
                }
            } else {
                workflows.put(def.name(), def);
                if (configuredOnBuilder) {
                    pendingMounts.put(def.name(), def);
                }
            }
        } finally {
            workflowLock.unlock();
        }
    }

    boolean unmountWorkflow(String workflowName, @Nullable Duration drainTimeout) {
        Objects.requireNonNull(workflowName, "workflowName");
        WorkflowDefinition<?, ?> removed;
        boolean wasPending;
        @Nullable Varde varde;
        workflowLock.lock();
        try {
            removed = workflows.remove(workflowName);
            if (removed == null) {
                return false;
            }
            wasPending = pendingMounts.remove(workflowName) != null;
            FlowRuntime rt = runtime;
            varde = rt != null ? rt.varde() : null;
        } finally {
            workflowLock.unlock();
        }
        if (!wasPending && varde != null) {
            if (drainTimeout != null) {
                varde.unmountTopic(removed.topic(), drainTimeout);
            } else {
                varde.unmountTopic(removed.topic());
            }
        }
        return true;
    }

    void addStartListener(Runnable listener) {
        startListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    void removeStartListener(Runnable listener) {
        startListeners.remove(listener);
    }

    @Nullable Varde vardeOrNull() {
        FlowRuntime rt = runtime;
        return rt != null ? rt.varde() : null;
    }

    private void onEngineStarted() {
        List<WorkflowDefinition<?, ?>> toMount;
        @Nullable Varde varde;
        workflowLock.lock();
        try {
            toMount = new ArrayList<>(pendingMounts.values());
            pendingMounts.clear();
            FlowRuntime rt = runtime;
            varde = rt != null ? rt.varde() : null;
        } finally {
            workflowLock.unlock();
        }
        if (varde != null) {
            for (WorkflowDefinition<?, ?> def : toMount) {
                varde.mountTopic(driverRegistration(def));
            }
        }
        for (Runnable listener : startListeners) {
            listener.run();
        }
    }

    // -------------------------------------------------------------------------
    // Tier 4: Durable workflows
    // -------------------------------------------------------------------------

    /** {@link #start(WorkflowRef, String, Object, StartOptions)} with default options. */
    public <I, O> RunHandle<O> start(WorkflowRef<I, O> ref, String businessKey, @Nullable I input) {
        return start(ref, businessKey, input, StartOptions.defaults());
    }

    /**
     * Starts a run of {@code ref} for {@code businessKey}, or returns the run that already claims the key (see
     * {@link KeyUniqueness}; {@link RunHandle#created()} tells which). The run and its first activation are stored
     * in the caller's transaction when the engine's {@link TransactionBinding} has one (for example Spring's
     * {@code @Transactional}), otherwise in a transaction of their own.
     *
     * @throws IllegalArgumentException if {@code ref} is not registered with this {@code VardeFlows}
     */
    public <I, O> RunHandle<O> start(WorkflowRef<I, O> ref, String businessKey, @Nullable I input,
                                     StartOptions options) {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        WorkflowDefinition<I, O> def = definition(ref);
        return inTransaction("start a run of workflow '" + ref.name() + "'",
            (rt, conn, pusher) -> startOn(rt, conn, pusher, def, businessKey, input, options));
    }

    /**
     * Atomically starts a run of {@code ref} for {@code businessKey} (if no open run already claims it)
     * and delivers {@code signal} with {@code payload} to that run in the same transaction.
     */
    public <I, O, S> RunHandle<O> startOrSignal(WorkflowRef<I, O> ref, String businessKey, @Nullable I input,
                                                SignalRef<S> signal, @Nullable S payload) {
        return startOrSignal(ref, businessKey, input, StartOptions.defaults(), signal, payload, null);
    }

    /**
     * Atomically starts a run of {@code ref} for {@code businessKey} (if no open run already claims it)
     * and delivers {@code signal} with {@code payload} and optional {@code dedupKey} in the same transaction.
     */
    public <I, O, S> RunHandle<O> startOrSignal(WorkflowRef<I, O> ref, String businessKey, @Nullable I input,
                                                StartOptions options, SignalRef<S> signal, @Nullable S payload,
                                                @Nullable String dedupKey) {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(signal, "signal");
        WorkflowDefinition<I, O> def = definition(ref);
        return inTransaction("start-or-signal workflow '" + ref.name() + "'", (rt, conn, pusher) -> {
            RunHandle<O> handle = startOn(rt, conn, pusher, def, businessKey, input, options);
            signalOn(rt, conn, pusher, handle.id(), signal, payload, dedupKey);
            return handle;
        });
    }

    /**
     * A client that starts runs on {@code connection}, in the caller's transaction (mirrors {@link Varde#on}). It never
     * commits or rolls back; call {@link TxClient#afterCommit()} after committing to wake workers at once.
     */
    public TxClient on(Connection connection) {
        Objects.requireNonNull(connection, "connection");
        FlowRuntime rt = requireRuntime();
        Varde.Pusher pusher = requireVarde(rt).on(connection);
        return new TxClient() {
            @Override
            public <I, O> RunHandle<O> start(WorkflowRef<I, O> ref, String businessKey, @Nullable I input,
                                             StartOptions options) {
                Objects.requireNonNull(ref, "ref");
                Objects.requireNonNull(businessKey, "businessKey");
                Objects.requireNonNull(options, "options");
                try {
                    return startOn(requireRuntime(), connection, pusher, definition(ref), businessKey, input, options);
                } catch (SQLException e) {
                    throw new VardeException("Failed to start a run of workflow '" + ref.name() + "'", e);
                }
            }

            @Override
            public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload,
                                             @Nullable String dedupKey) {
                Objects.requireNonNull(runId, "runId");
                Objects.requireNonNull(signal, "signal");
                try {
                    return signalOn(requireRuntime(), connection, pusher, runId, signal, payload, dedupKey);
                } catch (SQLException e) {
                    throw new VardeException("Failed to send signal '" + signal.name() + "' to run " + runId, e);
                }
            }

            @Override
            public boolean cancel(UUID runId, @Nullable String reason) {
                Objects.requireNonNull(runId, "runId");
                try {
                    return cancelOn(requireRuntime(), connection, pusher, runId, reason);
                } catch (SQLException e) {
                    throw new VardeException("Failed to cancel run " + runId, e);
                }
            }

            @Override
            public void afterCommit() {
                pusher.afterCommit();
            }
        };
    }

    /** The run {@code runId} of {@code ref}, or empty if there is none (or it belongs to another workflow). */
    public <O> Optional<RunHandle<O>> run(WorkflowRef<?, O> ref, UUID runId) {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(runId, "runId");
        FlowRuntime rt = requireRuntime();
        try {
            FlowStore.RunRef found = rt.flowStore().findRun(runId);
            if (found == null || !found.workflow().equals(ref.name())) {
                return Optional.empty();
            }
            return Optional.of(new DefaultRunHandle<>(this, ref, runId, found.businessKey(), false));
        } catch (SQLException e) {
            throw new VardeException("Failed to look up run " + runId, e);
        }
    }

    /** The newest run of {@code ref} for {@code businessKey}, or empty if there is none. */
    public <O> Optional<RunHandle<O>> run(WorkflowRef<?, O> ref, String businessKey) {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(businessKey, "businessKey");
        FlowRuntime rt = requireRuntime();
        try {
            FlowStore.RunRef found = rt.flowStore().findRun(ref.name(), businessKey);
            if (found == null) {
                return Optional.empty();
            }
            return Optional.of(new DefaultRunHandle<>(this, ref, found.id(), businessKey, false));
        } catch (SQLException e) {
            throw new VardeException("Failed to look up a run of workflow '" + ref.name() + "'", e);
        }
    }

    /** {@link #signal(UUID, SignalRef, Object, String)} without a deduplication key. */
    public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload) {
        return signal(runId, signal, payload, null);
    }

    /**
     * Sends {@code signal} to run {@code runId}: the signal is stored in the run's inbox ({@code varde.flow_signal})
     * and the run is woken, in the caller's transaction when the engine's {@link TransactionBinding} has one, otherwise
     * in a transaction of its own. The run receives it with {@link Flow#await(SignalRef)} or {@link Flow#awaitAny};
     * signals wait in the inbox until a wait takes them.
     *
     * @param dedupKey when not null, a second signal with the same name and key to the same run is dropped
     *                 ({@link SignalDelivery#DUPLICATE}), for example a webhook's event id
     */
    public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload, @Nullable String dedupKey) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(signal, "signal");
        return inTransaction("send signal '" + signal.name() + "' to run " + runId,
            (rt, conn, pusher) -> signalOn(rt, conn, pusher, runId, signal, payload, dedupKey));
    }

    /**
     * Sends {@code signal} to the newest open run of {@code workflow} for {@code businessKey};
     * {@link SignalDelivery#RUN_NOT_OPEN} when there is none. See {@link #signal(UUID, SignalRef, Object, String)}.
     */
    public <S> SignalDelivery signal(WorkflowRef<?, ?> workflow, String businessKey, SignalRef<S> signal,
                                     @Nullable S payload, @Nullable String dedupKey) {
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(signal, "signal");
        definition(workflow);
        return inTransaction("send signal '" + signal.name() + "' to workflow '" + workflow.name() + "'",
            (rt, conn, pusher) -> {
                UUID runId = rt.flowStore().findOpenRun(conn, workflow.name(), businessKey);
                return runId == null
                    ? SignalDelivery.RUN_NOT_OPEN
                    : signalOn(rt, conn, pusher, runId, signal, payload, dedupKey);
            });
    }

    private <S> SignalDelivery signalOn(FlowRuntime rt, Connection conn, Varde.Pusher pusher, UUID runId,
                                        SignalRef<S> signal, @Nullable S payload, @Nullable String dedupKey)
        throws SQLException {
        FlowStore store = rt.flowStore();
        FlowStore.RunState run = store.runState(conn, runId);
        if (run == null || run.status().isTerminal()) {
            return SignalDelivery.RUN_NOT_OPEN;
        }
        WorkflowDefinition<?, ?> def = workflows.get(run.workflow());
        if (def == null) {
            throw new IllegalArgumentException("Run " + runId + " belongs to workflow '" + run.workflow()
                + "', which is not registered with this VardeFlows");
        }
        CheckpointValues.Stored encoded = rt.values().encode("signal '" + signal.name() + "'", payload,
            CheckpointValues.Declared.exact(signal.payloadType().type()), rt.engineCodecs());
        if (!store.insertSignal(conn, runId, signal.name(), dedupKey, encoded, rt.now())) {
            return SignalDelivery.DUPLICATE;
        }
        // A stuck run keeps its signals for when it is revived; waking it would only dead-letter it again.
        if (run.status() != RunStatus.STUCK && run.status() != RunStatus.COMPENSATION_FAILED) {
            pusher.push(def.wakeUp(runId).build());
        }
        return SignalDelivery.DELIVERED;
    }

    /** {@link #cancel(UUID, String)} without a reason. */
    public boolean cancel(UUID runId) {
        return cancel(runId, null);
    }

    /**
     * Requests cancellation of run {@code runId}. If the run is already terminal (or does not exist), this is a no-op
     * and returns {@code false}. Otherwise it marks {@code cancel_requested = true} (recording {@code reason} if none
     * was set) and wakes the driver task so the run transitions to {@link RunStatus#CANCELLED}. Runs in the caller's
     * transaction when the engine's {@link TransactionBinding} has one, otherwise in a transaction of its own.
     *
     * @return {@code true} if the run was open and cancellation was recorded, {@code false} if already terminal or missing
     */
    public boolean cancel(UUID runId, @Nullable String reason) {
        Objects.requireNonNull(runId, "runId");
        return inTransaction("cancel run " + runId,
            (rt, conn, pusher) -> cancelOn(rt, conn, pusher, runId, reason));
    }

    private boolean cancelOn(FlowRuntime rt, Connection conn, Varde.Pusher pusher, UUID runId, @Nullable String reason)
        throws SQLException {
        FlowStore store = rt.flowStore();
        FlowStore.RunState run = store.runState(conn, runId);
        if (run == null || run.status().isTerminal()) {
            return false;
        }
        WorkflowDefinition<?, ?> def = workflows.get(run.workflow());
        if (def == null) {
            throw new IllegalArgumentException("Run " + runId + " belongs to workflow '" + run.workflow()
                + "', which is not registered with this VardeFlows");
        }
        if (!store.requestCancel(conn, runId, reason, rt.now())) {
            return false;
        }
        pusher.push(def.wakeUp(runId).build());
        for (FlowStore.RunRef child : store.propagateCancel(conn, runId, reason, rt.now())) {
            WorkflowDefinition<?, ?> childDef = workflows.get(child.workflow());
            if (childDef != null) {
                pusher.push(childDef.wakeUp(child.id()).build());
            }
        }
        return true;
    }

    /** Requests cancellation of the newest open run of {@code workflow} for {@code businessKey}. */
    public boolean cancel(WorkflowRef<?, ?> workflow, String businessKey, @Nullable String reason) {
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        definition(workflow);
        return inTransaction("cancel workflow '" + workflow.name() + "' for key '" + businessKey + "'",
            (rt, conn, pusher) -> {
                UUID runId = rt.flowStore().findOpenRun(conn, workflow.name(), businessKey);
                return runId != null && cancelOn(rt, conn, pusher, runId, reason);
            });
    }

    /**
     * Stages a workflow start on {@code task}'s commit hook so the {@code flow_run} row and its driver
     * task commit atomically with {@code task}'s success and inherit {@code parentId}/{@code rootId} lineage.
     */
    <I, O> void stageStartOnTask(Task<?> task, WorkflowRef<I, O> ref, String businessKey, @Nullable I input,
                                 StartOptions options) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        FlowRuntime rt = requireRuntime();
        WorkflowDefinition<I, O> def = definition(ref);
        KeyUniqueness uniqueness = options.keyUniqueness() != null
            ? options.keyUniqueness()
            : def.options().keyUniqueness();
        CheckpointValues.Stored encoded = rt.values().encode("input of workflow '" + def.name() + "'", input,
            CheckpointValues.Declared.exact(def.ref().inputType().type()), rt.engineCodecs());
        task.onCommit(conn -> {
            FlowStore store = rt.flowStore();
            for (int attempt = 0; attempt < 3; attempt++) {
                Instant now = rt.now();
                UUID existing = store.findClaimingRun(conn, def.name(), businessKey, now);
                if (existing != null) {
                    return;
                }
                UUID id = UUID.randomUUID();
                FlowStore.NewRun run = new FlowStore.NewRun(id, def.name(), businessKey, uniquenessMode(uniqueness),
                    uniqueness instanceof KeyUniqueness.ForDuration(Duration window) ? window.toMillis() : null,
                    def.options().version(), encoded, now);
                if (store.insertRun(conn, run)) {
                    TaskDraft.Builder<String> driver = TaskDraft.builder(def.topic(), id.toString())
                        .payload(id.toString())
                        .coalesce();
                    if (options.delay() != null) {
                        driver.delay(options.delay());
                    } else if (options.runAt() != null) {
                        driver.runAt(options.runAt());
                    }
                    task.push(driver.build());
                    return;
                }
            }
            throw new VardeException("Could not start or find a run of workflow '" + def.name() + "' for key '"
                + businessKey + "'");
        });
    }

    /**
     * Stages a signal delivery on {@code task}'s commit hook so the signal row and wake-up task commit
     * atomically with {@code task}'s success.
     */
    <S> void stageSignalOnTask(Task<?> task, WorkflowRef<?, ?> workflow, String businessKey, SignalRef<S> signal,
                               @Nullable S payload, @Nullable String dedupKey) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(signal, "signal");
        FlowRuntime rt = requireRuntime();
        WorkflowDefinition<?, ?> def = definition(workflow);
        CheckpointValues.Stored encoded = rt.values().encode("signal '" + signal.name() + "'", payload,
            CheckpointValues.Declared.exact(signal.payloadType().type()), rt.engineCodecs());
        task.onCommit(conn -> {
            FlowStore store = rt.flowStore();
            UUID runId = store.findOpenRun(conn, def.name(), businessKey);
            if (runId == null) {
                return;
            }
            FlowStore.RunState run = store.runState(conn, runId);
            if (run == null || run.status().isTerminal()) {
                return;
            }
            if (!store.insertSignal(conn, runId, signal.name(), dedupKey, encoded, rt.now())) {
                return;
            }
            if (run.status() != RunStatus.STUCK && run.status() != RunStatus.COMPENSATION_FAILED) {
                task.push(def.wakeUp(runId).build());
            }
        });
    }

    /** Work on one connection with a pusher for it. */
    @FunctionalInterface
    interface TxWork<R> {
        R run(FlowRuntime rt, Connection conn, Varde.Pusher pusher) throws SQLException;
    }

    /** Operator API for inspecting and managing workflow runs. */
    public FlowAdmin admin() {
        return new FlowAdmin(this);
    }

    <R> R inAdminTransaction(String what, TxWork<R> work) {
        return inTransaction(what, work);
    }

    @Nullable WorkflowDefinition<?, ?> definitionByName(String name) {
        return workflows.get(name);
    }

    java.util.List<String> registeredWorkflowNames() {
        return workflows.keySet().stream().sorted().toList();
    }

    /** Runs {@code work} in the caller's bound transaction, or in a new one. */
    private <R> R inTransaction(String what, TxWork<R> work) {
        FlowRuntime rt = requireRuntime();
        Varde varde = requireVarde(rt);
        try {
            Optional<TransactionBinding.ActiveTransaction> active = rt.transactionBinding().current();
            if (active.isPresent()) {
                TransactionBinding.ActiveTransaction tx = active.get();
                Connection conn = tx.connection().orElseThrow(
                    () -> new VardeException("Active transaction is not bound to Varde's DataSource"));
                Varde.Pusher pusher = varde.on(conn);
                R result = work.run(rt, conn, pusher);
                tx.afterCommit(pusher::afterCommit);
                return result;
            }
            try (Connection conn = rt.flowStore().dataSource().getConnection()) {
                boolean autoCommit = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    Varde.Pusher pusher = varde.on(conn);
                    R result = work.run(rt, conn, pusher);
                    conn.commit();
                    pusher.afterCommit();
                    return result;
                } catch (SQLException | RuntimeException e) {
                    try {
                        conn.rollback();
                    } catch (SQLException suppressed) {
                        e.addSuppressed(suppressed);
                    }
                    throw e;
                } finally {
                    conn.setAutoCommit(autoCommit);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to " + what, e);
        }
    }

    private <I, O> RunHandle<O> startOn(FlowRuntime rt, Connection conn, Varde.Pusher pusher,
                                        WorkflowDefinition<I, O> def, String businessKey, @Nullable I input,
                                        StartOptions options) throws SQLException {
        KeyUniqueness uniqueness = options.keyUniqueness() != null
            ? options.keyUniqueness()
            : def.options().keyUniqueness();
        CheckpointValues.Stored encoded = rt.values().encode("input of workflow '" + def.name() + "'", input,
            CheckpointValues.Declared.exact(def.ref().inputType().type()), rt.engineCodecs());
        FlowStore store = rt.flowStore();
        // A concurrent start may win the key between the lookup and the insert; the next lookup then finds it.
        for (int attempt = 0; attempt < 3; attempt++) {
            Instant now = rt.now();
            UUID existing = store.findClaimingRun(conn, def.name(), businessKey, now);
            if (existing != null) {
                return new DefaultRunHandle<>(this, def.ref(), existing, businessKey, false);
            }
            UUID id = UUID.randomUUID();
            FlowStore.NewRun run = new FlowStore.NewRun(id, def.name(), businessKey, uniquenessMode(uniqueness),
                uniqueness instanceof KeyUniqueness.ForDuration(Duration window) ? window.toMillis() : null,
                def.options().version(), encoded, now);
            if (store.insertRun(conn, run)) {
                TaskDraft.Builder<String> driver = TaskDraft.builder(def.topic(), id.toString())
                    .payload(id.toString())
                    .coalesce();
                if (options.delay() != null) {
                    driver.delay(options.delay());
                } else if (options.runAt() != null) {
                    driver.runAt(options.runAt());
                }
                pusher.push(driver.build());
                return new DefaultRunHandle<>(this, def.ref(), id, businessKey, true);
            }
        }
        throw new VardeException("Could not start or find a run of workflow '" + def.name() + "' for key '"
            + businessKey + "'");
    }

    private static short uniquenessMode(KeyUniqueness uniqueness) {
        return switch (uniqueness) {
            case KeyUniqueness.Forever _ -> 0;
            case KeyUniqueness.WhileOpen _ -> 1;
            case KeyUniqueness.ForDuration _ -> 2;
        };
    }

    /** The registered definition of {@code ref}, checked to have the same types. */
    @SuppressWarnings("unchecked")
    <I, O> WorkflowDefinition<I, O> definition(WorkflowRef<I, O> ref) {
        WorkflowDefinition<?, ?> def = workflows.get(ref.name());
        if (def == null) {
            throw new IllegalArgumentException("Workflow '" + ref.name() + "' is not registered with this VardeFlows;"
                + " register it with VardeFlows.builder().workflow(ref, workflow)");
        }
        if (!def.ref().equals(ref)) {
            throw new IllegalArgumentException("Workflow '" + ref.name() + "' is registered as " + def.ref()
                + ", not " + ref);
        }
        return (WorkflowDefinition<I, O>) def;
    }

    FlowTestHooks testHooks() {
        return testHooks;
    }

    FlowRuntime runtime() {
        return requireRuntime();
    }

    private static Varde requireVarde(FlowRuntime rt) {
        Varde varde = rt.varde();
        if (varde == null) {
            throw new IllegalStateException("VardeFlows has no workflows registered");
        }
        return varde;
    }

    /** Starts runs on a caller's connection; see {@link VardeFlows#on(Connection)}. */
    public interface TxClient {

        default <I, O> RunHandle<O> start(WorkflowRef<I, O> ref, String businessKey, @Nullable I input) {
            return start(ref, businessKey, input, StartOptions.defaults());
        }

        <I, O> RunHandle<O> start(WorkflowRef<I, O> ref, String businessKey, @Nullable I input, StartOptions options);

        /** Sends a signal on the connection; see {@link VardeFlows#signal(UUID, SignalRef, Object, String)}. */
        <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload, @Nullable String dedupKey);

        default <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload) {
            return signal(runId, signal, payload, null);
        }

        /** Requests cancellation on the connection; see {@link VardeFlows#cancel(UUID, String)}. */
        boolean cancel(UUID runId, @Nullable String reason);

        default boolean cancel(UUID runId) {
            return cancel(runId, null);
        }

        /** Wakes workers for the runs started since the last call; call it after committing the connection. */
        void afterCommit();
    }

    // -------------------------------------------------------------------------
    // Tier 3: Checkpointed tasks
    // -------------------------------------------------------------------------

    /**
     * Wraps {@code handler} so its {@link Checkpoints} steps survive retries: on each attempt, steps completed by
     * earlier attempts return their stored result instead of running again.
     *
     * <ul>
     *   <li>{@link Decision#success()}: the task's checkpoints are deleted in the same transaction that records
     *       the success.</li>
     *   <li>Retries, {@link Decision#later(Duration)} and dead letters keep them, so the next attempt resumes after
     *       the last completed step. A revived dead letter ({@code VardeAdmin.reviveDeadLetters} or
     *       {@code reviveWithPayload}) runs under a new task id and adopts the dead letter's checkpoints on its first
     *       step.</li>
     *   <li>A {@link CheckpointException} (steps renamed or reordered, a stored type that no longer resolves, a
     *       result whose type cannot be captured) dead-letters the task, whatever the handler returned, since
     *       retrying the same code cannot succeed.</li>
     * </ul>
     *
     * <p>Works on {@code FIFO} and {@code SINGULAR} topics, and on encrypted ones through
     * {@code VardeCrypto.decryptingTaskHandler}. The returned handler can be registered before the engine is built;
     * it needs the engine to be {@linkplain #configure configured} with this {@code VardeFlows} and started.
     */
    public <T> TaskHandler<T> checkpointed(CheckpointedHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        return task -> {
            FlowRuntime rt = requireRuntime();
            CheckpointSession session = new CheckpointSession(task, rt);
            Decision decision;
            try {
                decision = handler.handle(task, session);
            } catch (Exception e) {
                CheckpointException failure = session.failure();
                if (failure != null) {
                    if (!failure.equals(e)) {
                        failure.addSuppressed(e);
                    }
                    return Decision.deadLetter(failure);
                }
                throw e;
            } finally {
                maybePrune(rt);
            }
            CheckpointException failure = session.failure();
            if (failure != null) {
                return Decision.deadLetter(failure);
            }
            if (decision instanceof Decision.Success && session.touched()) {
                long taskId = task.id();
                task.onCommit(conn -> rt.store().deleteTask(conn, taskId));
            }
            return decision;
        };
    }

    /**
     * Deletes checkpoints older than {@link Builder#orphanedCheckpointRetention(Duration)} whose task is neither
     * queued nor dead-lettered (it finished some other way than success, or was deleted). Safe to run at any time and
     * on several nodes at once.
     *
     * @return the number of checkpoints deleted
     */
    public int pruneOrphanedCheckpoints() {
        FlowRuntime rt = requireRuntime();
        Instant cutoff = rt.now().minus(orphanRetention);
        int total = 0;
        try {
            int deleted;
            do {
                deleted = rt.store().pruneOrphans(cutoff, PRUNE_BATCH);
                total += deleted;
            } while (deleted == PRUNE_BATCH);
        } catch (SQLException e) {
            throw new VardeException("Failed to prune orphaned flow checkpoints", e);
        }
        return total;
    }

    /**
     * Deletes finished workflow runs whose retention ({@code flow_run.expires_at}) has passed, along with their
     * cascaded journal entries, signals and state. Safe to run at any time and on several nodes at once.
     *
     * @return the number of runs deleted
     */
    public int pruneExpiredRuns() {
        FlowRuntime rt = requireRuntime();
        Instant now = rt.now();
        int total = 0;
        try {
            int deleted;
            do {
                deleted = rt.flowStore().pruneExpiredRuns(now, PRUNE_BATCH);
                total += deleted;
            } while (deleted == PRUNE_BATCH);
        } catch (SQLException e) {
            throw new VardeException("Failed to prune expired flow runs", e);
        }
        return total;
    }

    /** One bounded prune batch of expired runs, at most once per runPruneInterval on this node; never fails the activation. */
    void maybePruneRuns(FlowRuntime rt) {
        if (runPruneInterval.isZero()) {
            return;
        }
        Instant now = rt.now();
        Instant due = nextRunPrune.get();
        if (now.isBefore(due) || !nextRunPrune.compareAndSet(due, now.plus(runPruneInterval))) {
            return;
        }
        try {
            int deleted = rt.flowStore().pruneExpiredRuns(now, PRUNE_BATCH);
            if (deleted > 0) {
                log.debug("Pruned {} expired flow runs", deleted);
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Pruning expired flow runs failed: {}", e.toString());
        }
    }

    /** One bounded prune batch, at most once per prune interval on this node; never fails the task. */
    private void maybePrune(FlowRuntime rt) {
        if (pruneInterval.isZero()) {
            return;
        }
        Instant now = rt.now();
        Instant due = nextPrune.get();
        if (now.isBefore(due) || !nextPrune.compareAndSet(due, now.plus(pruneInterval))) {
            return;
        }
        try {
            int deleted = rt.store().pruneOrphans(now.minus(orphanRetention), PRUNE_BATCH);
            if (deleted > 0) {
                log.debug("Pruned {} orphaned flow checkpoints", deleted);
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Pruning orphaned flow checkpoints failed: {}", e.toString());
        }
    }

    private FlowRuntime requireRuntime() {
        FlowRuntime rt = runtime;
        if (rt == null) {
            throw new IllegalStateException(
                "VardeFlows is not running: register it with Varde.builder(ds).configure(flows) and call varde.start()");
        }
        return rt;
    }

    /** Unbinds from the engine and stops the {@code LISTEN} connection of awaits; the engine also does this on {@link Varde#close()}. */
    @Override
    public void close() {
        FlowRuntime rt = runtime;
        runtime = null;
        if (rt != null) {
            rt.watcher().close();
        }
    }

    private final class LifecycleExtension implements TopicExtension {
        private final Runnable engineStartHook = VardeFlows.this::onEngineStarted;
        private volatile @Nullable VardeEngine attachedEngine;

        @Override
        public String name() {
            return "varde-flow";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return false;
        }

        @Override
        public void onStart(ExtensionContext context) {
            SqlSchema schema = SqlSchema.of(context.schema());
            CheckpointStore store = new CheckpointStore(context.dataSource(), schema);
            if (migrateSchema) {
                store.migrate();
            }
            String doneChannel = context.schema() + "_flow_done";
            Varde varde = context.varde();
            runtime = new FlowRuntime(store, new FlowStore(context.dataSource(), schema, doneChannel), values,
                context.codecs(), checkpointCodecs, context.clock(), context.transactionBinding(),
                varde, new RunWatcher(context.dataSource(), doneChannel), workflows::get);
            if (varde instanceof VardeEngine engine) {
                attachedEngine = engine;
                engine.addFamilyStartListener(engineStartHook);
            } else {
                onEngineStarted();
            }
        }

        @Override
        public void onClose() {
            VardeEngine engine = attachedEngine;
            attachedEngine = null;
            if (engine != null) {
                engine.removeFamilyStartListener(engineStartHook);
            }
            VardeFlows.this.close();
        }
    }

    public static final class Builder {
        private boolean migrateSchema = true;
        private final Map<String, Class<?>> typeAliases = new LinkedHashMap<>();
        private CheckpointCodecs checkpointCodecs = CheckpointCodecs.ENGINE;
        private Duration orphanRetention = DEFAULT_ORPHAN_RETENTION;
        private Duration pruneInterval = DEFAULT_PRUNE_INTERVAL;
        private Duration runPruneInterval = DEFAULT_RUN_PRUNE_INTERVAL;
        private final Map<String, WorkflowDefinition<?, ?>> workflows = new LinkedHashMap<>();

        private Builder() {}

        /** Registers {@code workflow} under {@code ref} with {@link WorkflowOptions#defaults()}. */
        public <I, O> Builder workflow(WorkflowRef<I, O> ref, WorkflowHandler<I, O> workflow) {
            return workflow(ref, WorkflowOptions.defaults(), workflow);
        }

        /**
         * Registers {@code workflow} under {@code ref}: {@link VardeFlows#configure} adds its driver topic
         * {@code flow.<name>}, and {@link VardeFlows#start} starts runs of it.
         *
         * @throws IllegalArgumentException if a workflow with the same name is already registered
         */
        public <I, O> Builder workflow(WorkflowRef<I, O> ref, WorkflowOptions options, WorkflowHandler<I, O> workflow) {
            WorkflowDefinition<I, O> def = new WorkflowDefinition<>(ref, options, workflow);
            if (workflows.putIfAbsent(ref.name(), def) != null) {
                throw new IllegalArgumentException("Workflow '" + ref.name() + "' is already registered");
            }
            return this;
        }

        /** Registers a {@link WorkflowRegistration}; see {@link #workflow(WorkflowRef, WorkflowOptions, WorkflowHandler)}. */
        public <I, O> Builder registration(WorkflowRegistration<I, O> registration) {
            Objects.requireNonNull(registration, "registration");
            return workflow(registration.ref(), registration.options(), registration.workflow());
        }

        /**
         * Whether to create the flow tables when the engine starts (default {@code true}). Turn off when the schema is
         * managed by Flyway or a DDL-privileged role; the DDL is {@code io/github/khopland/varde/flow/db/V001__varde_flow.sql}.
         */
        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        /**
         * Replays values stored under the class name {@code legacyClassName} as {@code targetType}, so renaming or
         * moving a class does not break tasks that checkpointed it before the deploy.
         */
        public Builder typeAlias(String legacyClassName, Class<?> targetType) {
            Objects.requireNonNull(legacyClassName, "legacyClassName");
            Objects.requireNonNull(targetType, "targetType");
            if (legacyClassName.isBlank()) {
                throw new IllegalArgumentException("legacyClassName must not be blank");
            }
            Class<?> previous = typeAliases.putIfAbsent(legacyClassName, targetType);
            if (previous != null && previous != targetType) {
                throw new IllegalArgumentException("Type alias '" + legacyClassName + "' already maps to " + previous.getName());
            }
            return this;
        }

        /** Chooses the codecs that store checkpoint values per task (default: the engine's codecs). */
        public Builder checkpointCodecs(CheckpointCodecs checkpointCodecs) {
            this.checkpointCodecs = Objects.requireNonNull(checkpointCodecs, "checkpointCodecs");
            return this;
        }

        /** How old an orphaned checkpoint must be before it is pruned (default 7 days). */
        public Builder orphanedCheckpointRetention(Duration retention) {
            Objects.requireNonNull(retention, "retention");
            if (retention.isNegative()) {
                throw new IllegalArgumentException("orphanedCheckpointRetention must not be negative");
            }
            this.orphanRetention = retention;
            return this;
        }

        /**
         * How often checkpointed handlers on this node prune one batch of orphaned checkpoints (default 1 hour);
         * {@link Duration#ZERO} turns automatic pruning off (use {@link VardeFlows#pruneOrphanedCheckpoints()}).
         */
        public Builder checkpointPruneInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative()) {
                throw new IllegalArgumentException("checkpointPruneInterval must not be negative");
            }
            this.pruneInterval = interval;
            return this;
        }

        /**
         * How often workflow activations on this node prune one batch of expired terminal runs (default 1 hour);
         * {@link Duration#ZERO} turns automatic pruning off (use {@link VardeFlows#pruneExpiredRuns()}).
         */
        public Builder runPruneInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative()) {
                throw new IllegalArgumentException("runPruneInterval must not be negative");
            }
            this.runPruneInterval = interval;
            return this;
        }

        public VardeFlows build() {
            return new VardeFlows(this);
        }
    }
}
