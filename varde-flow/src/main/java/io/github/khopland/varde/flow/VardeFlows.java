package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of Varde Flow: durable workflows backed by Postgres and Varde topics.
 *
 * <p>Implements {@code Consumer<Varde.Builder>} for one-line wiring, freezes pre-start
 * {@link WorkflowHandler} registrations when {@link Varde#start()} runs, registers each workflow's
 * {@code flow.<name>} driver topic, creates its tables (unless {@link Builder#migrateSchema(boolean)
 * migrateSchema(false)}), and stores values with the engine's
 * {@link io.github.khopland.varde.PayloadCodecs}:
 * <pre>{@code
 * VardeFlows flows = VardeFlows.of(new OrderFulfillment(payments, shipping));
 *
 * Varde varde = Varde.builder(dataSource)
 *     .codecs(new JacksonPayloadCodecs(mapper))
 *     .configure(flows)
 *     .build();
 * varde.start();
 *
 * RunHandle<Receipt> run = flows.start(OrderFulfillment.class, "order-42", request);
 * }</pre>
 */
public final class VardeFlows implements Consumer<Varde.Builder>, AutoCloseable {

    /**
     * Classpath location of the flow scripts, for Flyway's {@code locations(...)}. They are numbered from
     * {@code V001} like the core's, so give them a Flyway instance of their own with its own history {@code table}.
     */
    public static final String FLYWAY_LOCATION = "classpath:io/github/khopland/varde/flow/db";

    /** Classpath changelog to include from Liquibase when managing the flow tables yourself. */
    public static final String LIQUIBASE_CHANGELOG =
        "classpath:io/github/khopland/varde/flow/db/liquibase/varde-flow-changelog.xml";

    static final Duration DEFAULT_RUN_PRUNE_INTERVAL = Duration.ofHours(1);
    private static final int PRUNE_BATCH = 1_000;
    private static final Duration FIRST_RUN_PRUNE = Duration.ofMinutes(1);

    private static final Logger log = LoggerFactory.getLogger(VardeFlows.class);

    private final boolean migrateSchema;
    private final CheckpointValues values;
    private final Duration runPruneInterval;
    private final WorkflowOptions defaultWorkflowOptions;
    private final Map<String, List<Consumer<WorkflowOptions.Builder>>> workflowOverrides;
    private final FlowObserver observer;

    private final ReentrantLock workflowLock = new ReentrantLock();
    private final Map<String, WorkflowDefinition<?, ?>> workflows = new ConcurrentHashMap<>();
    private final FlowTestHooks testHooks = new FlowTestHooks();
    private final AtomicBoolean frozen = new AtomicBoolean();

    private volatile @Nullable FlowRuntime runtime;
    private final AtomicReference<Instant> nextRunPrune = new AtomicReference<>(Instant.MIN);
    private volatile @Nullable Thread pruner;

    private VardeFlows(Builder builder) {
        this.migrateSchema = builder.migrateSchema;
        this.values = new CheckpointValues(builder.typeAliases);
        this.runPruneInterval = builder.runPruneInterval;
        this.defaultWorkflowOptions = builder.defaultWorkflowOptions;
        Map<String, List<Consumer<WorkflowOptions.Builder>>> ovCopy = new LinkedHashMap<>();
        for (Map.Entry<String, List<Consumer<WorkflowOptions.Builder>>> e : builder.workflowOverrides.entrySet()) {
            ovCopy.put(e.getKey(), List.copyOf(e.getValue()));
        }
        this.workflowOverrides = Map.copyOf(ovCopy);
        this.observer = FlowObserver.composite(builder.observers);
        for (WorkflowHandler<?, ?> handler : builder.handlers) {
            register(handler);
        }
    }

    /** Ordered names of the flow schema scripts under {@code io/github/khopland/varde/flow/db/}. */
    public static List<String> scriptNames() {
        return FlowStore.SCRIPT_NAMES;
    }

    /**
     * Every flow schema script rendered for {@code schema}, in order, for applying the DDL with your own tooling.
     * Flyway and Liquibase apply the bundled scripts as they are, which suits the default schema only.
     */
    public static List<String> script(SqlSchema schema) {
        return FlowStore.script(Objects.requireNonNull(schema, "schema"));
    }

    /** Creates the flow tables in the default schema; the engine's schema must exist. Idempotent. */
    public static void migrate(DataSource dataSource) {
        migrate(dataSource, SqlSchema.DEFAULT);
    }

    /** Creates the flow tables in {@code schema}; the engine's schema must exist. Idempotent. */
    public static void migrate(DataSource dataSource, SqlSchema schema) {
        FlowStore.migrate(Objects.requireNonNull(dataSource, "dataSource"), Objects.requireNonNull(schema, "schema"));
    }

    /** As {@link #migrate(DataSource, SqlSchema)}, for the schema called {@code schema}. */
    public static void migrate(DataSource dataSource, String schema) {
        migrate(dataSource, SqlSchema.of(schema));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static VardeFlows of(WorkflowHandler<?, ?>... handlers) {
        Builder b = builder();
        for (WorkflowHandler<?, ?> h : Objects.requireNonNull(handlers, "handlers")) {
            b.handler(h);
        }
        return b.build();
    }

    public static VardeFlows of(Collection<? extends WorkflowHandler<?, ?>> handlers) {
        Builder b = builder();
        b.handlers(handlers);
        return b.build();
    }

    /**
     * Registers a {@link WorkflowHandler} (or {@link VoidWorkflowHandler}) before {@link Varde#start()}.
     * Calling this after {@link Varde#start()} throws {@link IllegalStateException}.
     */
    @SuppressWarnings("unchecked")
    public <I, O> void register(WorkflowHandler<I, O> handler) {
        Objects.requireNonNull(handler, "handler");
        WorkflowDescriptor<I, O> desc = (WorkflowDescriptor<I, O>) WorkflowDescriptor.resolveRaw(handler.getClass());
        workflowLock.lock();
        try {
            if (frozen.get()) {
                throw new IllegalStateException(
                    "Cannot register WorkflowHandler '" + desc.name()
                        + "' after Varde.start(); register all workflows before starting");
            }
            if (workflows.containsKey(desc.name())) {
                throw new IllegalArgumentException("Workflow '" + desc.name() + "' is already registered");
            }
            WorkflowOptions.Builder opts = defaultWorkflowOptions.toBuilder();
            handler.configure(opts);
            List<Consumer<WorkflowOptions.Builder>> overrides = workflowOverrides.get(desc.name());
            if (overrides != null) {
                for (Consumer<WorkflowOptions.Builder> override : overrides) {
                    override.accept(opts);
                }
            }
            workflows.put(desc.name(), new WorkflowDefinition<>(desc, opts.build(), handler));
        } finally {
            workflowLock.unlock();
        }
    }

    /** Registers Varde Flow's lifecycle extension on {@code builder}; use via {@code Varde.builder(ds).configure(flows)}. */
    @Override
    public void accept(Varde.Builder builder) {
        configure(builder);
    }

    /** Registers Varde Flow's lifecycle extension on {@code builder}. */
    public Varde.Builder configure(Varde.Builder builder) {
        Objects.requireNonNull(builder, "builder");
        builder.extension(new LifecycleExtension());
        return builder;
    }

    private <I, O> InternalTopic<String> driverInternalTopic(WorkflowDefinition<I, O> def) {
        return InternalTopic.of(
            def.topicName(),
            WorkflowDefinition.STRING_TYPE,
            def.topicOptions(),
            new WorkflowDriver<>(def, this::requireRuntime, testHooks, this::maybePruneRuns)
        );
    }

    // -------------------------------------------------------------------------
    // Executable workflow handles
    // -------------------------------------------------------------------------

    /**
     * Returns a lightweight executable producer handle for {@code workflow}. Safe to call before
     * or after {@link Varde#start()}, with no circular dependency on the handler instance.
     */
    public <I, O> Workflow<I, O> workflow(Class<? extends WorkflowSpec<I, O>> workflow) {
        return new Workflow<>(this, WorkflowDescriptor.resolve(workflow));
    }

    // -------------------------------------------------------------------------
    // Starting, querying, signalling, and cancelling workflows
    // -------------------------------------------------------------------------

    /** {@link #start(Class, String, Object, StartOptions)} with default options. */
    public <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
        return start(workflow, businessKey, input, StartOptions.defaults());
    }

    /**
     * Starts a run of {@code workflow} for {@code businessKey}, or returns the run that already claims the key.
     */
    public <I, O> RunHandle<O> start(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) {
        return start(WorkflowDescriptor.resolve(workflow), businessKey, input, options);
    }

    <I, O> RunHandle<O> start(
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        WorkflowDefinition<I, O> def = definition(desc);
        return inTransaction("start a run of workflow '" + desc.name() + "'",
            (rt, conn, pusher) -> startOn(rt, conn, pusher, def, businessKey, input, options));
    }

    /** Atomically starts a run (if no open run claims {@code businessKey}) and delivers non-null {@code signalPayload}. */
    @SuppressWarnings("unchecked")
    public <I, O> RunHandle<O> startOrSignal(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input,
        Object signalPayload
    ) {
        Objects.requireNonNull(signalPayload, "signalPayload");
        return startOrSignal(workflow, businessKey, input, StartOptions.defaults(),
            (Class<Object>) signalPayload.getClass(), signalPayload, null);
    }

    /** Atomically starts a run (if no open run claims {@code businessKey}) and delivers {@code signalType}. */
    public <I, O, S> RunHandle<O> startOrSignal(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input,
        Class<S> signalType,
        @Nullable S payload
    ) {
        return startOrSignal(workflow, businessKey, input, StartOptions.defaults(), signalType, payload, null);
    }

    /** Atomically starts a run and delivers {@code signalType} with optional {@code dedupKey} in one transaction. */
    public <I, O, S> RunHandle<O> startOrSignal(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input,
        StartOptions options,
        Class<S> signalType,
        @Nullable S payload,
        @Nullable String dedupKey
    ) {
        WorkflowDescriptor<I, O> desc = WorkflowDescriptor.resolve(workflow);
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(signalType, "signalType");
        WorkflowDefinition<I, O> def = definition(desc);
        return inTransaction("start-or-signal workflow '" + desc.name() + "'", (rt, conn, pusher) -> {
            RunHandle<O> handle = startOn(rt, conn, pusher, def, businessKey, input, options);
            signalOn(rt, conn, pusher, handle.id(), signalType, payload, dedupKey);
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
        return new DefaultTxClient(connection, pusher);
    }

    <I, O> RunHandle<O> startOnConnection(
        Connection connection,
        TxClient client,
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        Varde.Pusher pusher = ((DefaultTxClient) client).pusher;
        try {
            return startOn(requireRuntime(), connection, pusher, definition(desc), businessKey, input, options);
        } catch (SQLException e) {
            throw new VardeException("Failed to start a run of workflow '" + desc.name() + "'", e);
        }
    }

    private final class DefaultTxClient implements TxClient {
        private final Connection connection;
        private final Varde.Pusher pusher;

        private DefaultTxClient(Connection connection, Varde.Pusher pusher) {
            this.connection = connection;
            this.pusher = pusher;
        }

        @Override
        public <I, O> RunHandle<O> start(
            Class<? extends WorkflowSpec<I, O>> workflow,
            String businessKey,
            @Nullable I input,
            StartOptions options
        ) {
            return startOnConnection(connection, this, WorkflowDescriptor.resolve(workflow), businessKey, input, options);
        }

        @Override
        public <I, O, S> RunHandle<O> startOrSignal(
            Class<? extends WorkflowSpec<I, O>> workflow,
            String businessKey,
            @Nullable I input,
            StartOptions options,
            Class<S> signalType,
            @Nullable S payload,
            @Nullable String dedupKey
        ) {
            WorkflowDescriptor<I, O> desc = WorkflowDescriptor.resolve(workflow);
            Objects.requireNonNull(businessKey, "businessKey");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(signalType, "signalType");
            WorkflowDefinition<I, O> def = definition(desc);
            FlowRuntime rt = requireRuntime();
            try {
                RunHandle<O> handle = startOn(rt, connection, pusher, def, businessKey, input, options);
                signalOn(rt, connection, pusher, handle.id(), signalType, payload, dedupKey);
                return handle;
            } catch (SQLException e) {
                throw new VardeException("Failed to start-or-signal workflow '" + desc.name() + "'", e);
            }
        }

        @Override
        public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload,
                                         @Nullable String dedupKey) {
            Objects.requireNonNull(runId, "runId");
            Objects.requireNonNull(signalType, "signalType");
            try {
                return signalOn(requireRuntime(), connection, pusher, runId, signalType, payload, dedupKey);
            } catch (SQLException e) {
                throw new VardeException(
                    "Failed to send signal '" + SpecResolver.resolveName(signalType) + "' to run " + runId, e);
            }
        }

        @Override
        public <S> SignalDelivery signal(
            Class<? extends WorkflowSpec<?, ?>> workflow,
            String businessKey,
            Class<S> signalType,
            @Nullable S payload,
            @Nullable String dedupKey
        ) {
            WorkflowDescriptor<?, ?> desc = WorkflowDescriptor.resolveRaw(workflow);
            Objects.requireNonNull(businessKey, "businessKey");
            Objects.requireNonNull(signalType, "signalType");
            definition(desc);
            FlowRuntime rt = requireRuntime();
            try {
                UUID runId = rt.flowStore().findOpenRun(connection, desc.name(), businessKey);
                return runId == null
                    ? SignalDelivery.RUN_NOT_OPEN
                    : signalOn(rt, connection, pusher, runId, signalType, payload, dedupKey);
            } catch (SQLException e) {
                throw new VardeException(
                    "Failed to send signal '" + SpecResolver.resolveName(signalType) + "' to workflow '" + desc.name() + "'", e);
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
        public boolean cancel(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey, @Nullable String reason) {
            WorkflowDescriptor<?, ?> desc = WorkflowDescriptor.resolveRaw(workflow);
            Objects.requireNonNull(businessKey, "businessKey");
            definition(desc);
            FlowRuntime rt = requireRuntime();
            try {
                UUID runId = rt.flowStore().findOpenRun(connection, desc.name(), businessKey);
                return runId != null && cancelOn(rt, connection, pusher, runId, reason);
            } catch (SQLException e) {
                throw new VardeException("Failed to cancel workflow '" + desc.name() + "' for key '" + businessKey + "'", e);
            }
        }

        @Override
        public void afterCommit() {
            pusher.afterCommit();
        }
    }

    /** The run {@code runId} of {@code workflow}, or empty if there is none (or it belongs to another workflow). */
    public <O> Optional<RunHandle<O>> run(Class<? extends WorkflowSpec<?, O>> workflow, UUID runId) {
        return run(WorkflowDescriptor.resolveOutput(workflow), runId);
    }

    <O> Optional<RunHandle<O>> run(WorkflowDescriptor<?, O> desc, UUID runId) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(runId, "runId");
        FlowRuntime rt = requireRuntime();
        try {
            FlowStore.RunRef found = rt.flowStore().findRun(runId);
            if (found == null || !found.workflow().equals(desc.name())) {
                return Optional.empty();
            }
            return Optional.of(new DefaultRunHandle<>(this, desc, runId, found.businessKey(), false));
        } catch (SQLException e) {
            throw new VardeException("Failed to look up run " + runId, e);
        }
    }

    /** The newest run of {@code workflow} for {@code businessKey}, or empty if there is none. */
    public <O> Optional<RunHandle<O>> run(Class<? extends WorkflowSpec<?, O>> workflow, String businessKey) {
        return run(WorkflowDescriptor.resolveOutput(workflow), businessKey);
    }

    <O> Optional<RunHandle<O>> run(WorkflowDescriptor<?, O> desc, String businessKey) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        FlowRuntime rt = requireRuntime();
        try {
            FlowStore.RunRef found = rt.flowStore().findRun(desc.name(), businessKey);
            if (found == null) {
                return Optional.empty();
            }
            return Optional.of(new DefaultRunHandle<>(this, desc, found.id(), businessKey, false));
        } catch (SQLException e) {
            throw new VardeException("Failed to look up a run of workflow '" + desc.name() + "'", e);
        }
    }

    /** Sends a non-null signal {@code payload} (keyed by {@code payload.getClass()}) to run {@code runId}. */
    @SuppressWarnings("unchecked")
    public SignalDelivery signal(UUID runId, Object payload) {
        Objects.requireNonNull(payload, "payload");
        return signal(runId, (Class<Object>) payload.getClass(), payload, null);
    }

    /** Sends {@code signalType} without a deduplication key to run {@code runId}. */
    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
        return signal(runId, signalType, payload, null);
    }

    /** Sends {@code signalType} to run {@code runId} with optional {@code dedupKey}. */
    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(signalType, "signalType");
        String signalName = SpecResolver.resolveName(signalType);
        return inTransaction("send signal '" + signalName + "' to run " + runId,
            (rt, conn, pusher) -> signalOn(rt, conn, pusher, runId, signalType, payload, dedupKey));
    }

    /** Sends a non-null signal {@code payload} to the newest open run of {@code workflow} for {@code businessKey}. */
    @SuppressWarnings("unchecked")
    public SignalDelivery signal(
        Class<? extends WorkflowSpec<?, ?>> workflow,
        String businessKey,
        Object payload
    ) {
        Objects.requireNonNull(payload, "payload");
        return signal(WorkflowDescriptor.resolveRaw(workflow), businessKey,
            (Class<Object>) payload.getClass(), payload, null);
    }

    /** Sends {@code signalType} to the newest open run of {@code workflow} for {@code businessKey}. */
    public <S> SignalDelivery signal(
        Class<? extends WorkflowSpec<?, ?>> workflow,
        String businessKey,
        Class<S> signalType,
        @Nullable S payload
    ) {
        return signal(WorkflowDescriptor.resolveRaw(workflow), businessKey, signalType, payload, null);
    }

    /** Sends {@code signalType} with {@code dedupKey} to the newest open run of {@code workflow} for {@code businessKey}. */
    public <S> SignalDelivery signal(
        Class<? extends WorkflowSpec<?, ?>> workflow,
        String businessKey,
        Class<S> signalType,
        @Nullable S payload,
        @Nullable String dedupKey
    ) {
        return signal(WorkflowDescriptor.resolveRaw(workflow), businessKey, signalType, payload, dedupKey);
    }

    <S> SignalDelivery signal(
        WorkflowDescriptor<?, ?> desc,
        String businessKey,
        Class<S> signalType,
        @Nullable S payload,
        @Nullable String dedupKey
    ) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(signalType, "signalType");
        definition(desc);
        String signalName = SpecResolver.resolveName(signalType);
        return inTransaction("send signal '" + signalName + "' to workflow '" + desc.name() + "'",
            (rt, conn, pusher) -> {
                UUID runId = rt.flowStore().findOpenRun(conn, desc.name(), businessKey);
                return runId == null
                    ? SignalDelivery.RUN_NOT_OPEN
                    : signalOn(rt, conn, pusher, runId, signalType, payload, dedupKey);
            });
    }

    /** A signal's name and encoded payload. */
    private record Signal(String name, CheckpointValues.Stored payload) {}

    private static <S> Signal encodeSignal(FlowRuntime rt, Class<S> signalType, @Nullable S payload) {
        String signalName = SpecResolver.resolveName(signalType);
        return new Signal(signalName, rt.values().encode("signal '" + signalName + "'", payload,
            CheckpointValues.Declared.exact(signalType), rt.engineCodecs()));
    }

    private <S> SignalDelivery signalOn(
        FlowRuntime rt,
        Connection conn,
        Varde.Pusher pusher,
        UUID runId,
        Class<S> signalType,
        @Nullable S payload,
        @Nullable String dedupKey
    ) throws SQLException {
        return signalOn(rt, conn, pusher::push, runId, encodeSignal(rt, signalType, payload), dedupKey);
    }

    /** Stores a signal for an open run and wakes it; {@code push} stages the wake-up in the caller's transaction. */
    private SignalDelivery signalOn(
        FlowRuntime rt,
        Connection conn,
        Consumer<TaskDraft<String>> push,
        UUID runId,
        Signal signal,
        @Nullable String dedupKey
    ) throws SQLException {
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
        if (!store.insertSignal(conn, runId, signal.name(), dedupKey, signal.payload(), rt.now())) {
            return SignalDelivery.DUPLICATE;
        }
        if (run.status() != RunStatus.STUCK && run.status() != RunStatus.COMPENSATION_FAILED) {
            push.accept(def.wakeUp(runId).build());
        }
        return SignalDelivery.DELIVERED;
    }

    /** {@link #cancel(UUID, String)} without a reason. */
    public boolean cancel(UUID runId) {
        return cancel(runId, null);
    }

    /**
     * Requests cancellation of run {@code runId}. A {@link RunStatus#COMPENSATION_FAILED} run compensates again from
     * where it stopped. A {@link RunStatus#STUCK} run is replayed to find its compensations, so it stays stuck unless
     * the code matches its journal again; {@link FlowAdmin#terminate} ends it as it is.
     */
    public boolean cancel(UUID runId, @Nullable String reason) {
        return cancel(null, runId, reason);
    }

    boolean cancel(@Nullable Duration queryTimeout, UUID runId, @Nullable String reason) {
        Objects.requireNonNull(runId, "runId");
        return inTransaction(queryTimeout, "cancel run " + runId,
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
    public boolean cancel(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey, @Nullable String reason) {
        return cancel(WorkflowDescriptor.resolveRaw(workflow), businessKey, reason);
    }

    boolean cancel(WorkflowDescriptor<?, ?> desc, String businessKey, @Nullable String reason) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        definition(desc);
        return inTransaction("cancel workflow '" + desc.name() + "' for key '" + businessKey + "'",
            (rt, conn, pusher) -> {
                UUID runId = rt.flowStore().findOpenRun(conn, desc.name(), businessKey);
                return runId != null && cancelOn(rt, conn, pusher, runId, reason);
            });
    }

    <I, O> void stageStartOnTask(
        Task<?> task,
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        FlowRuntime rt = requireRuntime();
        WorkflowDefinition<I, O> def = definition(desc);
        CheckpointValues.Stored encoded = encodeInput(rt, def, input);
        task.onCommit(conn -> startOn(rt, conn, task::push, def, businessKey, encoded, options));
    }

    <S> void stageSignalOnTask(
        Task<?> task,
        WorkflowDescriptor<?, ?> desc,
        String businessKey,
        Class<S> signalType,
        @Nullable S payload,
        @Nullable String dedupKey
    ) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(signalType, "signalType");
        FlowRuntime rt = requireRuntime();
        WorkflowDefinition<?, ?> def = definition(desc);
        Signal encoded = encodeSignal(rt, signalType, payload);
        task.onCommit(conn -> {
            UUID runId = rt.flowStore().findOpenRun(conn, def.name(), businessKey);
            if (runId != null) {
                signalOn(rt, conn, task::push, runId, encoded, dedupKey);
            }
        });
    }

    @FunctionalInterface
    interface TxWork<R> {
        R run(FlowRuntime rt, Connection conn, Varde.Pusher pusher) throws SQLException;
    }

    /** Operator API for inspecting and managing workflow runs. */
    public FlowAdmin admin() {
        return new FlowAdmin(this);
    }

    <R> R inAdminTransaction(@Nullable Duration queryTimeout, String what, TxWork<R> work) {
        return inTransaction(queryTimeout, what, work);
    }

    @Nullable WorkflowDefinition<?, ?> definitionByName(String name) {
        return workflows.get(name);
    }

    WorkflowDefinition<?, ?> requireDefinitionByName(String name) {
        WorkflowDefinition<?, ?> def = workflows.get(name);
        if (def == null) {
            throw new IllegalArgumentException("Workflow '" + name + "' is not registered with this VardeFlows");
        }
        return def;
    }

    List<String> registeredWorkflowNames() {
        return workflows.keySet().stream().sorted().toList();
    }

    private <R> R inTransaction(String what, TxWork<R> work) {
        return inTransaction(null, what, work);
    }

    private static Connection timed(Connection conn, @Nullable Duration queryTimeout) {
        return queryTimeout == null ? conn : QueryTimeouts.wrap(conn, queryTimeout);
    }

    private <R> R inTransaction(@Nullable Duration queryTimeout, String what, TxWork<R> work) {
        FlowRuntime rt = requireRuntime();
        Varde varde = requireVarde(rt);
        try {
            Optional<TransactionBinding.ActiveTransaction> active = rt.transactionBinding().current();
            if (active.isPresent()) {
                TransactionBinding.ActiveTransaction tx = active.get();
                Connection conn = tx.connection().orElseThrow(
                    () -> new VardeException("Active transaction is not bound to Varde's DataSource"));
                Varde.Pusher pusher = varde.on(conn);
                R result;
                try {
                    result = work.run(rt, timed(conn, queryTimeout), pusher);
                } finally {
                    tx.release(conn);
                }
                tx.afterCommit(pusher::afterCommit);
                return result;
            }
            try (Connection conn = rt.flowStore().dataSource().getConnection()) {
                Varde.Pusher pusher = varde.on(conn);
                R result = ExtensionJdbc.inTransaction(conn, c -> work.run(rt, timed(c, queryTimeout), pusher));
                pusher.afterCommit();
                return result;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to " + what, e);
        }
    }

    private <I, O> RunHandle<O> startOn(
        FlowRuntime rt,
        Connection conn,
        Varde.Pusher pusher,
        WorkflowDefinition<I, O> def,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) throws SQLException {
        return startOn(rt, conn, pusher::push, def, businessKey, encodeInput(rt, def, input), options);
    }

    private static <I> CheckpointValues.Stored encodeInput(FlowRuntime rt, WorkflowDefinition<I, ?> def,
                                                          @Nullable I input) {
        return rt.values().encode("input of workflow '" + def.name() + "'", input,
            CheckpointValues.Declared.exact(def.inputType().type()), rt.engineCodecs());
    }

    /**
     * Starts a run of {@code def} for {@code businessKey}, or finds the run that already claims the key. {@code push}
     * stages the new run's driver task in the caller's transaction.
     */
    private <I, O> RunHandle<O> startOn(
        FlowRuntime rt,
        Connection conn,
        Consumer<TaskDraft<String>> push,
        WorkflowDefinition<I, O> def,
        String businessKey,
        CheckpointValues.Stored encoded,
        StartOptions options
    ) throws SQLException {
        KeyUniqueness uniqueness = options.keyUniqueness() != null
            ? options.keyUniqueness()
            : def.options().keyUniqueness();
        FlowStore store = rt.flowStore();
        for (int attempt = 0; attempt < 3; attempt++) {
            Instant now = rt.now();
            UUID existing = store.findClaimingRun(conn, def.name(), businessKey, now);
            if (existing != null) {
                return new DefaultRunHandle<>(this, def.descriptor(), existing, businessKey, false);
            }
            UUID id = UUID.randomUUID();
            FlowStore.NewRun run = new FlowStore.NewRun(id, def.name(), businessKey, uniquenessMode(uniqueness),
                uniqueness instanceof KeyUniqueness.ForDuration(Duration window) ? window.toMillis() : null,
                def.options().version(), encoded, now);
            if (store.insertRun(conn, run)) {
                TaskDraft.Builder<String> driver = def.wakeUp(id);
                if (options.delay() != null) {
                    driver.delay(options.delay());
                } else if (options.runAt() != null) {
                    driver.runAt(options.runAt());
                }
                push.accept(driver.build());
                return new DefaultRunHandle<>(this, def.descriptor(), id, businessKey, true);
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

    @SuppressWarnings("unchecked")
    <I, O> WorkflowDefinition<I, O> definition(WorkflowDescriptor<I, O> desc) {
        WorkflowDefinition<?, ?> def = workflows.get(desc.name());
        if (def == null) {
            throw new IllegalArgumentException("Workflow '" + desc.name() + "' is not registered with this VardeFlows;"
                + " register it via VardeFlows.builder().handler(...) or flows.register(...) before Varde.start()");
        }
        if (!def.descriptor().equals(desc)) {
            throw new IllegalArgumentException("Workflow '" + desc.name() + "' is registered as " + def.descriptor()
                + ", not " + desc);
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
            throw new IllegalStateException("VardeFlows is not attached to a Varde engine");
        }
        return varde;
    }

    /** Starts runs and sends signals on a caller's connection; see {@link VardeFlows#on(Connection)}. */
    public interface TxClient {

        default <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
            return start(workflow, businessKey, input, StartOptions.defaults());
        }

        <I, O> RunHandle<O> start(
            Class<? extends WorkflowSpec<I, O>> workflow,
            String businessKey,
            @Nullable I input,
            StartOptions options
        );

        @SuppressWarnings("unchecked")
        default <I, O> RunHandle<O> startOrSignal(
            Class<? extends WorkflowSpec<I, O>> workflow,
            String businessKey,
            @Nullable I input,
            Object signalPayload
        ) {
            Objects.requireNonNull(signalPayload, "signalPayload");
            return startOrSignal(workflow, businessKey, input, StartOptions.defaults(),
                (Class<Object>) signalPayload.getClass(), signalPayload, null);
        }

        default <I, O, S> RunHandle<O> startOrSignal(
            Class<? extends WorkflowSpec<I, O>> workflow,
            String businessKey,
            @Nullable I input,
            Class<S> signalType,
            @Nullable S payload
        ) {
            return startOrSignal(workflow, businessKey, input, StartOptions.defaults(), signalType, payload, null);
        }

        <I, O, S> RunHandle<O> startOrSignal(
            Class<? extends WorkflowSpec<I, O>> workflow,
            String businessKey,
            @Nullable I input,
            StartOptions options,
            Class<S> signalType,
            @Nullable S payload,
            @Nullable String dedupKey
        );

        @SuppressWarnings("unchecked")
        default SignalDelivery signal(UUID runId, Object payload) {
            Objects.requireNonNull(payload, "payload");
            return signal(runId, (Class<Object>) payload.getClass(), payload, null);
        }

        default <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
            return signal(runId, signalType, payload, null);
        }

        <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey);

        @SuppressWarnings("unchecked")
        default SignalDelivery signal(
            Class<? extends WorkflowSpec<?, ?>> workflow,
            String businessKey,
            Object payload
        ) {
            Objects.requireNonNull(payload, "payload");
            return signal(workflow, businessKey, (Class<Object>) payload.getClass(), payload, null);
        }

        default <S> SignalDelivery signal(
            Class<? extends WorkflowSpec<?, ?>> workflow,
            String businessKey,
            Class<S> signalType,
            @Nullable S payload
        ) {
            return signal(workflow, businessKey, signalType, payload, null);
        }

        <S> SignalDelivery signal(
            Class<? extends WorkflowSpec<?, ?>> workflow,
            String businessKey,
            Class<S> signalType,
            @Nullable S payload,
            @Nullable String dedupKey
        );

        boolean cancel(UUID runId, @Nullable String reason);

        default boolean cancel(UUID runId) {
            return cancel(runId, null);
        }

        boolean cancel(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey, @Nullable String reason);

        default boolean cancel(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey) {
            return cancel(workflow, businessKey, null);
        }

        void afterCommit();
    }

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

    /**
     * Prunes one batch after an activation, at most once per interval while nothing is left behind. The
     * {@link #pruneLoop} does the rest; this keeps nodes that process tasks by hand clean too.
     */
    void maybePruneRuns(FlowRuntime rt) {
        if (runPruneInterval.isZero()) {
            return;
        }
        Instant now = rt.now();
        Instant due = nextRunPrune.get();
        Instant next = now.plus(runPruneInterval);
        if (now.isBefore(due) || !nextRunPrune.compareAndSet(due, next)) {
            return;
        }
        if (pruneBatch(rt) == PRUNE_BATCH) {
            nextRunPrune.compareAndSet(next, now);
        }
    }

    /** Deletes every expired run once per interval, in small transactions, for as long as {@code rt} is running. */
    private void pruneLoop(FlowRuntime rt) {
        Duration wait = runPruneInterval.compareTo(FIRST_RUN_PRUNE) < 0 ? runPruneInterval : FIRST_RUN_PRUNE;
        try {
            while (true) {
                Thread.sleep(wait);
                wait = runPruneInterval;
                do {
                    if (!rt.equals(runtime)) {
                        return;
                    }
                } while (pruneBatch(rt) == PRUNE_BATCH);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // closed
        }
    }

    private int pruneBatch(FlowRuntime rt) {
        try {
            int deleted = rt.flowStore().pruneExpiredRuns(rt.now(), PRUNE_BATCH);
            if (deleted > 0) {
                log.debug("Pruned {} expired flow runs", deleted);
            }
            return deleted;
        } catch (SQLException | RuntimeException e) {
            if (rt.equals(runtime)) {
                log.warn("Pruning expired flow runs failed: {}", e.toString());
            }
            return 0;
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

    @Override
    public void close() {
        FlowRuntime rt = runtime;
        runtime = null;
        Thread pruning = pruner;
        if (pruning != null) {
            pruning.interrupt();
        }
        if (rt != null) {
            rt.watcher().close();
        }
    }

    private final class LifecycleExtension implements TopicExtension {
        @Override
        public String name() {
            return "varde-flow";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return false;
        }

        @Override
        public void onBeforeStart(InternalTopicRegistrar registrar) {
            workflowLock.lock();
            try {
                frozen.set(true);
                for (String overrideName : workflowOverrides.keySet()) {
                    if (!workflows.containsKey(overrideName)) {
                        throw new IllegalArgumentException(
                            "Workflow options override configured for unknown workflow '" + overrideName
                                + "' (registered workflows: " + workflows.keySet() + ")");
                    }
                }
                for (WorkflowDefinition<?, ?> def : workflows.values()) {
                    registrar.register(driverInternalTopic(def));
                }
            } finally {
                workflowLock.unlock();
            }
        }

        @Override
        public void onStart(ExtensionContext context) {
            SqlSchema schema = SqlSchema.of(context.schema());
            String doneChannel = context.schema() + "_flow_done";
            FlowStore flowStore = new FlowStore(context.dataSource(), schema, doneChannel);
            if (migrateSchema) {
                flowStore.migrate();
            }
            Varde varde = context.varde();
            FlowRuntime started = new FlowRuntime(flowStore, values,
                context.codecs(), context.clock(), context.transactionBinding(),
                varde, new RunWatcher(context.dataSource(), doneChannel), workflows::get, observer);
            runtime = started;
            if (context.nodeId() != 0 && !runPruneInterval.isZero()) {
                pruner = Thread.ofVirtual().name("varde-flow-prune").start(() -> pruneLoop(started));
            }
        }

        @Override
        public void onClose() {
            VardeFlows.this.close();
        }
    }

    public static final class Builder {
        private boolean migrateSchema = true;
        private final Map<String, Class<?>> typeAliases = new LinkedHashMap<>();
        private Duration runPruneInterval = DEFAULT_RUN_PRUNE_INTERVAL;
        private final List<WorkflowHandler<?, ?>> handlers = new ArrayList<>();
        private WorkflowOptions defaultWorkflowOptions = WorkflowOptions.defaults();
        private final Map<String, List<Consumer<WorkflowOptions.Builder>>> workflowOverrides = new LinkedHashMap<>();
        private final List<FlowObserver> observers = new ArrayList<>();

        private Builder() {}

        public Builder handler(WorkflowHandler<?, ?> handler) {
            handlers.add(Objects.requireNonNull(handler, "handler"));
            return this;
        }

        public Builder handlers(Collection<? extends WorkflowHandler<?, ?>> handlers) {
            for (WorkflowHandler<?, ?> h : Objects.requireNonNull(handlers, "handlers")) {
                handler(h);
            }
            return this;
        }

        /** Sets global base {@link WorkflowOptions} applied before each handler's {@link WorkflowHandler#configure}. */
        public Builder defaultWorkflowOptions(WorkflowOptions defaults) {
            this.defaultWorkflowOptions = Objects.requireNonNull(defaults, "defaults");
            return this;
        }

        /** Customizes global base {@link WorkflowOptions} applied before each handler's {@link WorkflowHandler#configure}. */
        public Builder defaultWorkflowOptions(Consumer<WorkflowOptions.Builder> customizer) {
            Objects.requireNonNull(customizer, "customizer");
            WorkflowOptions.Builder b = this.defaultWorkflowOptions.toBuilder();
            customizer.accept(b);
            this.defaultWorkflowOptions = b.build();
            return this;
        }

        /** Applies an external option override for {@code workflow} after {@link WorkflowHandler#configure}. */
        public Builder overrideWorkflowOptions(
            Class<? extends WorkflowSpec<?, ?>> workflow,
            Consumer<WorkflowOptions.Builder> override
        ) {
            return overrideWorkflowOptions(WorkflowDescriptor.resolveName(workflow), override);
        }

        /** Applies an external option override for {@code workflowName} after {@link WorkflowHandler#configure}. */
        public Builder overrideWorkflowOptions(String workflowName, Consumer<WorkflowOptions.Builder> override) {
            Objects.requireNonNull(workflowName, "workflowName");
            Objects.requireNonNull(override, "override");
            workflowOverrides.computeIfAbsent(workflowName, _ -> new ArrayList<>()).add(override);
            return this;
        }

        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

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

        /**
         * How often each processing node deletes runs past their workflow's retention (default one hour). Zero turns
         * it off; {@link VardeFlows#pruneExpiredRuns} still works.
         */
        public Builder runPruneInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative()) {
                throw new IllegalArgumentException("runPruneInterval must not be negative");
            }
            this.runPruneInterval = interval;
            return this;
        }

        /**
         * Registers a {@link FlowObserver} for workflow activations and steps. May be called multiple
         * times; observers are composed in registration order.
         */
        public Builder observer(FlowObserver observer) {
            observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public VardeFlows build() {
            return new VardeFlows(this);
        }
    }
}
