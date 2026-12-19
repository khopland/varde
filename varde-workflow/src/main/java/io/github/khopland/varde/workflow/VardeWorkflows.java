package io.github.khopland.varde.workflow;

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

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of Varde Workflow: batch-capable durable pipelines backed by Postgres and Varde topics.
 */
public final class VardeWorkflows implements Consumer<Varde.Builder>, AutoCloseable {

    public static final String FLYWAY_LOCATION = "classpath:io/github/khopland/varde/workflow/db";

    public static final String LIQUIBASE_CHANGELOG =
        "classpath:io/github/khopland/varde/workflow/db/liquibase/varde-workflow-changelog.xml";

    static final Duration DEFAULT_RUN_PRUNE_INTERVAL = Duration.ofHours(1);
    private static final int PRUNE_BATCH = 1_000;
    private static final Duration FIRST_RUN_PRUNE = Duration.ofMinutes(1);

    private static final Logger log = LoggerFactory.getLogger(VardeWorkflows.class);

    private final boolean migrateSchema;
    private final CheckpointValues values;
    private final Duration runPruneInterval;
    private final WorkflowOptions defaultWorkflowOptions;
    private final Map<String, List<Consumer<WorkflowOptions.Builder>>> workflowOverrides;
    private final WorkflowObserver observer;

    private final ReentrantLock workflowLock = new ReentrantLock();
    private final Map<String, WorkflowDefinition<?, ?>> workflows = new ConcurrentHashMap<>();
    private final WorkflowTestHooks testHooks = new WorkflowTestHooks();
    private final AtomicBoolean frozen = new AtomicBoolean();

    private volatile @Nullable WorkflowRuntime runtime;
    private final AtomicReference<Instant> nextRunPrune = new AtomicReference<>(Instant.MIN);
    private volatile @Nullable Thread pruner;

    private VardeWorkflows(Builder builder) {
        this.migrateSchema = builder.migrateSchema;
        this.values = new CheckpointValues(builder.typeAliases);
        this.runPruneInterval = builder.runPruneInterval;
        this.defaultWorkflowOptions = builder.defaultWorkflowOptions;
        Map<String, List<Consumer<WorkflowOptions.Builder>>> ovCopy = new LinkedHashMap<>();
        for (Map.Entry<String, List<Consumer<WorkflowOptions.Builder>>> e : builder.workflowOverrides.entrySet()) {
            ovCopy.put(e.getKey(), List.copyOf(e.getValue()));
        }
        this.workflowOverrides = Map.copyOf(ovCopy);
        this.observer = WorkflowObserver.composite(builder.observers);
        for (WorkflowHandler<?, ?> handler : builder.handlers) {
            register(handler);
        }
    }

    public static List<String> scriptNames() {
        return WorkflowStore.SCRIPT_NAMES;
    }

    public static List<String> script(SqlSchema schema) {
        return WorkflowStore.script(Objects.requireNonNull(schema, "schema"));
    }

    public static void migrate(DataSource dataSource) {
        migrate(dataSource, SqlSchema.DEFAULT);
    }

    public static void migrate(DataSource dataSource, SqlSchema schema) {
        WorkflowStore.migrate(Objects.requireNonNull(dataSource, "dataSource"), Objects.requireNonNull(schema, "schema"));
    }

    public static void migrate(DataSource dataSource, String schema) {
        migrate(dataSource, SqlSchema.of(schema));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static VardeWorkflows of(WorkflowHandler<?, ?>... handlers) {
        Builder b = builder();
        for (WorkflowHandler<?, ?> h : Objects.requireNonNull(handlers, "handlers")) {
            b.handler(h);
        }
        return b.build();
    }

    public static VardeWorkflows of(Collection<? extends WorkflowHandler<?, ?>> handlers) {
        return builder().handlers(handlers).build();
    }

    public static VardeWorkflows of(WorkflowHandlers handlers) {
        return builder().handlers(handlers).build();
    }

    @SuppressWarnings("unchecked")
    public <I, O> void register(WorkflowHandler<I, O> handler) {
        Objects.requireNonNull(handler, "handler");
        Class<?> specClass = handler.workflowSpec() != null ? handler.workflowSpec() : handler.getClass();
        WorkflowDescriptor<I, O> desc = (WorkflowDescriptor<I, O>) WorkflowDescriptor.resolveRaw(specClass);
        Workflow<I, O> compiled = Workflow.of(handler);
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
            workflows.put(desc.name(), new WorkflowDefinition<>(desc, opts.build(), compiled));
        } finally {
            workflowLock.unlock();
        }
    }

    public void register(WorkflowHandlers handlers) {
        Objects.requireNonNull(handlers, "handlers");
        for (WorkflowHandler<?, ?> h : handlers.handlers()) {
            register(h);
        }
    }

    @Override
    public void accept(Varde.Builder builder) {
        configure(builder);
    }

    public Varde.Builder configure(Varde.Builder builder) {
        Objects.requireNonNull(builder, "builder");
        builder.extension(new LifecycleExtension());
        return builder;
    }

    private <I, O> InternalTopic<String> driverInternalTopic(WorkflowDefinition<I, O> def) {
        return InternalTopic.batch(
            def.topicName(),
            WorkflowDefinition.STRING_TYPE,
            def.topicOptions(),
            new WorkflowDriver<>(def, this::runtime, testHooks, this::maybePruneRuns)
        );
    }

    // -------------------------------------------------------------------------
    // Producer client handle
    // -------------------------------------------------------------------------

    public <I, O> WorkflowClient<I, O> workflow(Class<? extends WorkflowSpec<I, O>> workflow) {
        return new WorkflowClient<>(this, WorkflowDescriptor.resolve(workflow));
    }

    // -------------------------------------------------------------------------
    // Starting, querying, signalling, and cancelling workflows
    // -------------------------------------------------------------------------

    public <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
        return start(workflow, businessKey, input, StartOptions.defaults());
    }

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
        return inTransaction("start workflow '" + desc.name() + "'",
            (rt, conn, pusher) -> startOn(rt, conn, pusher, def, businessKey, input, options));
    }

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

    public <I, O, S> RunHandle<O> startOrSignal(
        Class<? extends WorkflowSpec<I, O>> workflow,
        String businessKey,
        @Nullable I input,
        Class<S> signalType,
        @Nullable S payload
    ) {
        return startOrSignal(workflow, businessKey, input, StartOptions.defaults(), signalType, payload, null);
    }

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

    public <O> Optional<RunHandle<O>> run(Class<? extends WorkflowSpec<?, O>> workflow, UUID runId) {
        return run(WorkflowDescriptor.resolveOutput(workflow), runId);
    }

    <O> Optional<RunHandle<O>> run(WorkflowDescriptor<?, O> desc, UUID runId) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(runId, "runId");
        try {
            WorkflowStore.RunRef ref = runtime().store().findRun(runId);
            if (ref == null || !ref.workflowName().equals(desc.name())) {
                return Optional.empty();
            }
            return Optional.of(new DefaultRunHandle<>(this, ref.id(), ref.workflowName(), desc.outputType(), ref.businessKey(), false));
        } catch (SQLException e) {
            throw new VardeException("Failed to look up run " + runId, e);
        }
    }

    public <O> Optional<RunHandle<O>> run(Class<? extends WorkflowSpec<?, O>> workflow, String businessKey) {
        return run(WorkflowDescriptor.resolveOutput(workflow), businessKey);
    }

    <O> Optional<RunHandle<O>> run(WorkflowDescriptor<?, O> desc, String businessKey) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        try {
            WorkflowStore.RunRef ref = runtime().store().findRunByKey(desc.name(), businessKey);
            if (ref == null) {
                return Optional.empty();
            }
            return Optional.of(new DefaultRunHandle<>(this, ref.id(), ref.workflowName(), desc.outputType(), ref.businessKey(), false));
        } catch (SQLException e) {
            throw new VardeException("Failed to look up run for key '" + businessKey + "'", e);
        }
    }

    @SuppressWarnings("unchecked")
    public SignalDelivery signal(UUID runId, Object payload) {
        Objects.requireNonNull(payload, "payload");
        return signal(runId, (Class<Object>) payload.getClass(), payload, null);
    }

    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
        return signal(runId, signalType, payload, null);
    }

    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(signalType, "signalType");
        return inTransaction("signal run " + runId,
            (rt, conn, pusher) -> signalOn(rt, conn, pusher, runId, signalType, payload, dedupKey));
    }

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
        return inTransaction("signal workflow '" + desc.name() + "' key '" + businessKey + "'", (rt, conn, pusher) -> {
            UUID runId = rt.store().findOpenRunByKey(conn, desc.name(), businessKey);
            if (runId == null) {
                return SignalDelivery.NOT_FOUND;
            }
            return signalOn(rt, conn, pusher, runId, signalType, payload, dedupKey);
        });
    }

    public boolean cancel(UUID runId) {
        return cancel(runId, null);
    }

    public boolean cancel(UUID runId, @Nullable String reason) {
        Objects.requireNonNull(runId, "runId");
        return inTransaction("cancel run " + runId, (rt, conn, pusher) -> cancelOn(rt, conn, pusher, runId, reason));
    }

    public boolean cancel(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey, @Nullable String reason) {
        return cancel(WorkflowDescriptor.resolveRaw(workflow), businessKey, reason);
    }

    boolean cancel(WorkflowDescriptor<?, ?> desc, String businessKey, @Nullable String reason) {
        Objects.requireNonNull(desc, "workflow");
        Objects.requireNonNull(businessKey, "businessKey");
        return inTransaction("cancel workflow '" + desc.name() + "' key '" + businessKey + "'", (rt, conn, pusher) -> {
            UUID runId = rt.store().findOpenRunByKey(conn, desc.name(), businessKey);
            if (runId == null) {
                return false;
            }
            return cancelOn(rt, conn, pusher, runId, reason);
        });
    }

    public TxClient on(Connection connection) {
        Objects.requireNonNull(connection, "connection");
        WorkflowRuntime rt = runtime();
        Varde.Pusher pusher = rt.varde().on(connection);
        return new DefaultTxClient(connection, pusher);
    }

    public WorkflowAdmin admin() {
        return new WorkflowAdmin(this);
    }

    /** Manually triggers a single pruning pass of expired finished runs; returns how many were deleted. */
    public int pruneExpiredRuns() {
        try {
            return runtime().store().pruneExpiredRuns(runtime().now(), PRUNE_BATCH);
        } catch (SQLException e) {
            throw new VardeException("Failed to prune expired workflow runs", e);
        }
    }

    // -------------------------------------------------------------------------
    // Internal helpers
    // -------------------------------------------------------------------------

    <I, O> void stageStartOnTask(
        Task<?> task,
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) {
        WorkflowDefinition<I, O> def = definition(desc);
        task.onCommit(conn -> {
            WorkflowRuntime rt = runtime();
            Varde.Pusher pusher = rt.varde().on(conn);
            startOn(rt, conn, pusher, def, businessKey, input, options);
        });
    }

    <I, O> RunHandle<O> startOnConnection(
        Connection connection,
        TxClient client,
        WorkflowDescriptor<I, O> desc,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) {
        Varde.Pusher pusher = ((DefaultTxClient) client).pusher;
        try {
            return startOn(runtime(), connection, pusher, definition(desc), businessKey, input, options);
        } catch (SQLException e) {
            throw new VardeException("Failed to start workflow '" + desc.name() + "'", e);
        }
    }

    private <I, O> RunHandle<O> startOn(
        WorkflowRuntime rt,
        Connection conn,
        Varde.Pusher pusher,
        WorkflowDefinition<I, O> def,
        String businessKey,
        @Nullable I input,
        StartOptions options
    ) throws SQLException {
        Instant now = rt.now();
        KeyUniqueness uniqueness = options.keyUniqueness() != null
            ? options.keyUniqueness()
            : def.options().keyUniqueness();
        CheckpointValues.Stored encodedInput = rt.values().encode(
            "input of workflow '" + def.name() + "'",
            input,
            CheckpointValues.Declared.exact(def.inputType().type()),
            rt.engineCodecs()
        );
        UUID candidateId = UUID.randomUUID();
        boolean inserted = rt.store().insertRun(
            conn, candidateId, def.name(), businessKey, uniqueness,
            def.options().version(), encodedInput.contentType(), encodedInput.payload(), now
        );
        if (inserted) {
            WorkflowWaiter.enqueueDriverTask(pusher, def.topicName(), candidateId, options, now);
            return new DefaultRunHandle<>(this, candidateId, def.name(), def.outputType(), businessKey, true);
        }
        UUID existing = rt.store().findClaimingRun(conn, def.name(), businessKey, now);
        if (existing == null) {
            // Race with a run that just finished; retry once
            inserted = rt.store().insertRun(
                conn, candidateId, def.name(), businessKey, uniqueness,
                def.options().version(), encodedInput.contentType(), encodedInput.payload(), now
            );
            if (inserted) {
                WorkflowWaiter.enqueueDriverTask(pusher, def.topicName(), candidateId, options, now);
                return new DefaultRunHandle<>(this, candidateId, def.name(), def.outputType(), businessKey, true);
            }
            existing = rt.store().findClaimingRun(conn, def.name(), businessKey, now);
            if (existing == null) {
                throw new IllegalStateException("Conflict starting workflow '" + def.name() + "' for key '" + businessKey + "'");
            }
        }
        return new DefaultRunHandle<>(this, existing, def.name(), def.outputType(), businessKey, false);
    }

    @SuppressWarnings("unchecked")
    private <S> SignalDelivery signalOn(
        WorkflowRuntime rt,
        Connection conn,
        Varde.Pusher pusher,
        UUID runId,
        Class<S> signalType,
        @Nullable S payload,
        @Nullable String dedupKey
    ) throws SQLException {
        WorkflowStore.RunStatusRow row = rt.store().readRunStatus(conn, runId);
        if (row == null) {
            return SignalDelivery.NOT_FOUND;
        }
        if (row.status().isTerminal()) {
            return SignalDelivery.RUN_FINISHED;
        }
        String signalName = SpecResolver.resolveName(signalType);
        String contentType;
        byte[] bytes;
        if (payload == null) {
            contentType = CheckpointValues.NULL;
            bytes = new byte[0];
        } else {
            PayloadCodec<Object> codec = (PayloadCodec<Object>) rt.engineCodecs().codecFor(io.github.khopland.varde.TypeRef.of(signalType));
            if (codec == null) {
                throw new CheckpointException("No PayloadCodec registered for signal type " + signalType.getName());
            }
            contentType = codec.contentType();
            bytes = codec.encode(payload);
        }
        Instant now = rt.now();
        boolean inserted = rt.store().insertSignal(conn, runId, signalName, dedupKey, contentType, bytes, now);
        if (!inserted) {
            return SignalDelivery.DUPLICATE;
        }
        if (row.status() == RunStatus.WAITING) {
            WorkflowWaiter.enqueueDriverTask(
                pusher, WorkflowDefinition.TOPIC_PREFIX + row.workflowName(), runId, StartOptions.defaults(), now);
        }
        return SignalDelivery.DELIVERED;
    }

    private boolean cancelOn(
        WorkflowRuntime rt,
        Connection conn,
        Varde.Pusher pusher,
        UUID runId,
        @Nullable String reason
    ) throws SQLException {
        WorkflowStore.RunStatusRow row = rt.store().readRunStatus(conn, runId);
        if (row == null || !row.status().isOpen()) {
            return false;
        }
        Instant now = rt.now();
        boolean updated = rt.store().requestCancel(conn, runId, reason, now);
        if (!updated) {
            return false;
        }
        WorkflowWaiter.enqueueDriverTask(
            pusher, WorkflowDefinition.TOPIC_PREFIX + row.workflowName(), runId, StartOptions.defaults(), now);
        List<WorkflowStore.RunRef> children = rt.store().propagateCancel(conn, runId, reason, now);
        for (WorkflowStore.RunRef child : children) {
            WorkflowWaiter.enqueueDriverTask(
                pusher, WorkflowDefinition.TOPIC_PREFIX + child.workflowName(), child.id(), StartOptions.defaults(), now);
        }
        return true;
    }

    @FunctionalInterface
    private interface TxOp<R> {
        R run(WorkflowRuntime rt, Connection conn, Varde.Pusher pusher) throws SQLException;
    }

    private <R> R inTransaction(String action, TxOp<R> op) {
        WorkflowRuntime rt = runtime();
        Optional<TransactionBinding.ActiveTransaction> active = rt.transactionBinding().current();
        if (active.isPresent()) {
            TransactionBinding.ActiveTransaction tx = active.get();
            Optional<Connection> boundOpt = tx.connection();
            if (boundOpt.isPresent()) {
                Connection bound = boundOpt.get();
                try {
                    Varde.Pusher pusher = rt.varde().on(bound);
                    R result = op.run(rt, bound, pusher);
                    tx.afterCommit(pusher::afterCommit);
                    return result;
                } catch (SQLException e) {
                    throw new VardeException("Failed to " + action, e);
                } finally {
                    tx.release(bound);
                }
            }
        }
        Varde.Pusher pusher;
        R result;
        try (Connection conn = rt.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try {
                pusher = rt.varde().on(conn);
                result = op.run(rt, conn, pusher);
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to " + action, e);
        }
        pusher.afterCommit();
        return result;
    }

    @SuppressWarnings("unchecked")
    <I, O> WorkflowDefinition<I, O> definition(WorkflowDescriptor<I, O> desc) {
        WorkflowDefinition<?, ?> def = workflows.get(desc.name());
        if (def == null) {
            throw new IllegalArgumentException("Workflow '" + desc.name() + "' is not registered");
        }
        return (WorkflowDefinition<I, O>) def;
    }

    @Nullable WorkflowDefinition<?, ?> definitionByName(String name) {
        return workflows.get(name);
    }

    WorkflowDefinition<?, ?> requireDefinitionByName(String name) {
        WorkflowDefinition<?, ?> def = workflows.get(name);
        if (def == null) {
            throw new IllegalArgumentException("Workflow '" + name + "' is not registered");
        }
        return def;
    }

    List<String> registeredWorkflowNames() {
        return workflows.keySet().stream().sorted().toList();
    }

    WorkflowRuntime runtime() {
        WorkflowRuntime rt = this.runtime;
        if (rt == null) {
            throw new IllegalStateException("VardeWorkflows is not started; configure it on Varde and call Varde.start()");
        }
        return rt;
    }

    WorkflowTestHooks testHooks() {
        return testHooks;
    }

    private void maybePruneRuns(WorkflowRuntime rt) {
        Instant now = rt.now();
        Instant due = nextRunPrune.get();
        if (now.isBefore(due)) {
            return;
        }
        if (nextRunPrune.compareAndSet(due, now.plus(runPruneInterval))) {
            try {
                rt.store().pruneExpiredRuns(now, PRUNE_BATCH);
            } catch (SQLException e) {
                log.debug("Expired workflow run prune failed: {}", e.toString());
            }
        }
    }

    @Override
    public void close() {
        Thread p = this.pruner;
        if (p != null) {
            p.interrupt();
        }
        WorkflowRuntime rt = this.runtime;
        if (rt != null) {
            rt.close();
        }
    }

    private final class LifecycleExtension implements TopicExtension {

        @Override
        public String name() {
            return "varde-workflow";
        }

        @Override
        public boolean appliesTo(String topic, io.github.khopland.varde.TopicOptions options) {
            return false;
        }

        @Override
        public void onBeforeStart(InternalTopicRegistrar registrar) {
            workflowLock.lock();
            try {
                frozen.set(true);
                for (WorkflowDefinition<?, ?> def : workflows.values()) {
                    registrar.register(driverInternalTopic(def));
                }
            } finally {
                workflowLock.unlock();
            }
        }

        @Override
        public void onStart(ExtensionContext context) {
            SqlSchema sqlSchema = SqlSchema.of(context.schema());
            if (migrateSchema) {
                WorkflowStore.migrate(context.dataSource(), sqlSchema);
            }
            WorkflowRuntime rt = new WorkflowRuntime(
                context.varde(),
                context.dataSource(),
                sqlSchema,
                context.codecs(),
                values,
                context.clock(),
                context.transactionBinding(),
                observer,
                VardeWorkflows.this
            );
            runtime = rt;
            nextRunPrune.set(rt.now().plus(FIRST_RUN_PRUNE));
        }

        @Override
        public void onClose() {
            close();
        }
    }

    // -------------------------------------------------------------------------
    // TxClient & Builder
    // -------------------------------------------------------------------------

    public interface TxClient {
        default <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input) {
            return start(workflow, businessKey, input, StartOptions.defaults());
        }

        <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey,
                                  @Nullable I input, StartOptions options);

        <I, O, S> RunHandle<O> startOrSignal(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey,
                                             @Nullable I input, StartOptions options,
                                             Class<S> signalType, @Nullable S payload, @Nullable String dedupKey);

        <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey);

        <S> SignalDelivery signal(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey,
                                  Class<S> signalType, @Nullable S payload, @Nullable String dedupKey);

        boolean cancel(UUID runId, @Nullable String reason);

        void afterCommit();
    }

    private final class DefaultTxClient implements TxClient {
        private final Connection connection;
        private final Varde.Pusher pusher;

        private DefaultTxClient(Connection connection, Varde.Pusher pusher) {
            this.connection = connection;
            this.pusher = pusher;
        }

        @Override
        public <I, O> RunHandle<O> start(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey,
                                         @Nullable I input, StartOptions options) {
            return startOnConnection(connection, this, WorkflowDescriptor.resolve(workflow), businessKey, input, options);
        }

        @Override
        public <I, O, S> RunHandle<O> startOrSignal(Class<? extends WorkflowSpec<I, O>> workflow, String businessKey,
                                                    @Nullable I input, StartOptions options,
                                                    Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
            WorkflowDescriptor<I, O> desc = WorkflowDescriptor.resolve(workflow);
            WorkflowDefinition<I, O> def = definition(desc);
            WorkflowRuntime rt = runtime();
            try {
                RunHandle<O> handle = startOn(rt, connection, pusher, def, businessKey, input, options);
                signalOn(rt, connection, pusher, handle.id(), signalType, payload, dedupKey);
                return handle;
            } catch (SQLException e) {
                throw new VardeException("Failed to start-or-signal workflow '" + desc.name() + "'", e);
            }
        }

        @Override
        public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
            try {
                return signalOn(runtime(), connection, pusher, runId, signalType, payload, dedupKey);
            } catch (SQLException e) {
                throw new VardeException("Failed to signal run " + runId, e);
            }
        }

        @Override
        public <S> SignalDelivery signal(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey,
                                         Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
            WorkflowDescriptor<?, ?> desc = WorkflowDescriptor.resolveRaw(workflow);
            WorkflowRuntime rt = runtime();
            try {
                UUID runId = rt.store().findOpenRunByKey(connection, desc.name(), businessKey);
                if (runId == null) {
                    return SignalDelivery.NOT_FOUND;
                }
                return signalOn(rt, connection, pusher, runId, signalType, payload, dedupKey);
            } catch (SQLException e) {
                throw new VardeException("Failed to signal workflow '" + desc.name() + "'", e);
            }
        }

        @Override
        public boolean cancel(UUID runId, @Nullable String reason) {
            try {
                return cancelOn(runtime(), connection, pusher, runId, reason);
            } catch (SQLException e) {
                throw new VardeException("Failed to cancel run " + runId, e);
            }
        }

        @Override
        public void afterCommit() {
            pusher.afterCommit();
        }
    }

    public static final class Builder {
        private boolean migrateSchema = true;
        private Duration runPruneInterval = DEFAULT_RUN_PRUNE_INTERVAL;
        private WorkflowOptions defaultWorkflowOptions = WorkflowOptions.defaults();
        private final Map<String, List<Consumer<WorkflowOptions.Builder>>> workflowOverrides = new LinkedHashMap<>();
        private final Map<String, Class<?>> typeAliases = new LinkedHashMap<>();
        private final List<WorkflowHandler<?, ?>> handlers = new ArrayList<>();
        private final List<WorkflowObserver> observers = new ArrayList<>();

        private Builder() {}

        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        public Builder runPruneInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("runPruneInterval must be > 0");
            }
            this.runPruneInterval = interval;
            return this;
        }

        public Builder defaultWorkflowOptions(Consumer<WorkflowOptions.Builder> configurer) {
            Objects.requireNonNull(configurer, "configurer");
            WorkflowOptions.Builder b = defaultWorkflowOptions.toBuilder();
            configurer.accept(b);
            this.defaultWorkflowOptions = b.build();
            return this;
        }

        public Builder overrideWorkflowOptions(String workflowName, Consumer<WorkflowOptions.Builder> configurer) {
            Objects.requireNonNull(workflowName, "workflowName");
            Objects.requireNonNull(configurer, "configurer");
            workflowOverrides.computeIfAbsent(workflowName, _ -> new ArrayList<>()).add(configurer);
            return this;
        }

        public Builder typeAlias(String alias, Class<?> target) {
            Objects.requireNonNull(alias, "alias");
            Objects.requireNonNull(target, "target");
            typeAliases.put(alias, target);
            return this;
        }

        public Builder handler(WorkflowHandler<?, ?> handler) {
            handlers.add(Objects.requireNonNull(handler, "handler"));
            return this;
        }

        public Builder handlers(Collection<? extends WorkflowHandler<?, ?>> handlers) {
            Objects.requireNonNull(handlers, "handlers");
            for (WorkflowHandler<?, ?> h : handlers) {
                handler(h);
            }
            return this;
        }

        public Builder handlers(WorkflowHandlers grouped) {
            Objects.requireNonNull(grouped, "grouped");
            return handlers(grouped.handlers());
        }

        public Builder observer(WorkflowObserver observer) {
            observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public VardeWorkflows build() {
            return new VardeWorkflows(this);
        }
    }
}
