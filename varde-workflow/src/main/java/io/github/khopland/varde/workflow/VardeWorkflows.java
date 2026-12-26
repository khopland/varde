package io.github.khopland.varde.workflow;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.workflow.RunStore.Found;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Durable workflows for a {@link Varde} engine. Configure it on the engine's builder and start the engine:
 *
 * <pre>{@code
 * VardeWorkflows workflows = VardeWorkflows.of(new OrderFlow());
 * Varde varde = Varde.builder(dataSource).configure(workflows).build();
 * varde.start();
 * workflows.start(OrderFlow.class, "order-1", order);
 * }</pre>
 */
@Experimental
public final class VardeWorkflows extends WorkflowOperations implements Consumer<Varde.Builder> {

    private final Builder settings;
    private final Map<String, WorkflowDefinition<?, ?>> definitions = new ConcurrentHashMap<>();
    private volatile boolean frozen;
    private volatile @Nullable Engine engine;

    private VardeWorkflows(Builder settings) {
        this.settings = settings;
        settings.handlers.forEach(this::register);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static VardeWorkflows of(WorkflowHandler<?, ?>... handlers) {
        return builder().handlers(handlers).build();
    }

    /** Adds a workflow. This is possible until the engine starts. */
    public synchronized void register(WorkflowHandler<?, ?> handler) {
        WorkflowDefinition<?, ?> definition = WorkflowDefinition.of(handler, settings.defaults, settings.overrides);
        String name = definition.name();
        if (frozen) {
            throw new IllegalStateException("Cannot register workflow '" + name + "' after Varde.start()");
        }
        Checks.that(definitions.putIfAbsent(name, definition) == null, "Workflow '" + name + "' is already registered");
    }

    /** Adds these workflows to an engine: {@code Varde.builder(ds).configure(workflows)}. */
    @Override
    public void accept(Varde.Builder builder) {
        builder.extension(new Extension());
    }

    @Override
    Engine engine() {
        Engine running = engine;
        if (running == null) {
            throw new IllegalStateException("VardeWorkflows is not started; configure it on Varde and call Varde.start()");
        }
        return running;
    }

    @Override
    RunStore store() {
        return engine().store.join(null);
    }

    /** Operations on a connection of the caller's. Call {@link OnConnection#afterCommit} when it has committed. */
    public OnConnection on(Connection connection) {
        return new OnConnection(engine(), connection);
    }

    public static final class OnConnection extends WorkflowOperations {
        private final Engine engine;
        private final RunStore store;

        private OnConnection(Engine engine, Connection connection) {
            this.engine = engine;
            this.store = engine.store.join(connection);
        }

        @Override
        Engine engine() {
            return engine;
        }

        @Override
        RunStore store() {
            return store;
        }

        /** Wakes the workers. Without it, they find the runs a little later. */
        public void afterCommit() {
            store.committed();
        }
    }

    public <O> Optional<RunHandle<O>> run(Class<? extends WorkflowSpec<?, O>> workflow, UUID runId) {
        return find(workflow, store().find(runId));
    }

    /** The run that has this business key, open or finished. */
    public <O> Optional<RunHandle<O>> run(Class<? extends WorkflowSpec<?, O>> workflow, String businessKey) {
        return find(workflow, store().find(WorkflowDescriptor.nameOf(workflow), businessKey));
    }

    /** The run of the workflow with this name that has this business key, see {@link #start(String, String, Object, Class)}. */
    public <O> Optional<RunHandle<O>> run(String workflow, String businessKey, Class<O> outputType) {
        TypeRef<O> output = engine().descriptor(workflow, outputType).outputType();
        return Optional.ofNullable(store().find(workflow, businessKey)).map(run -> handle(run, output));
    }

    private <O> Optional<RunHandle<O>> find(Class<? extends WorkflowSpec<?, O>> workflow, @Nullable Found run) {
        return run == null || !run.info().workflowName().equals(WorkflowDescriptor.nameOf(workflow)) ? Optional.empty()
            : Optional.of(handle(run, WorkflowDescriptor.outputOf(workflow)));
    }

    public WorkflowAdmin admin() {
        return new WorkflowAdmin(this, null);
    }

    /** Deletes finished runs whose retention is over, up to a limit, and returns how many. Workers also do this. */
    public int pruneExpiredRuns() {
        return engine().prune();
    }

    Map<String, WorkflowDefinition<?, ?>> definitions() {
        return definitions;
    }

    private final class Extension implements TopicExtension {
        @Override
        public String name() {
            return "varde-workflow";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return false;
        }

        @Override
        public void onBeforeStart(InternalTopicRegistrar registrar) {
            synchronized (VardeWorkflows.this) {
                frozen = true;
            }
            definitions.values().forEach(definition -> registrar.register(topic(registrar, definition)));
        }

        private <I, O> InternalTopic<byte[]> topic(InternalTopicRegistrar registrar, WorkflowDefinition<I, O> definition) {
            return InternalTopic.batch(WorkflowDefinition.topic(definition.name()), TypeRef.of(byte[].class),
                definition.topicOptions(registrar), new WorkflowDriver<>(definition, VardeWorkflows.this::engine));
        }

        @Override
        public void onStart(ExtensionContext context) {
            engine = new Engine(context, definitions, settings.aliases,
                WorkflowObserver.composite(settings.observers), settings.pruneInterval);
        }
    }

    public static final class Builder {
        private Duration pruneInterval = Duration.ofHours(1);
        private Consumer<WorkflowOptions.Builder> defaults = _ -> {};
        private final Map<String, Consumer<WorkflowOptions.Builder>> overrides = new HashMap<>();
        private final Map<String, Class<?>> aliases = new HashMap<>();
        private final List<WorkflowHandler<?, ?>> handlers = new ArrayList<>();
        private final List<WorkflowObserver> observers = new ArrayList<>();

        private Builder() {}

        /** How often a node looks for finished runs whose retention is over, and deletes them all, some at a time. */
        public Builder runPruneInterval(Duration interval) {
            pruneInterval = Checks.positive(interval, "runPruneInterval");
            return this;
        }

        /** What a handler's {@link WorkflowHandler#configure} starts from. */
        public Builder defaultWorkflowOptions(Consumer<WorkflowOptions.Builder> configurer) {
            defaults = defaults.andThen(configurer);
            return this;
        }

        /** Applied after the handler's own {@link WorkflowHandler#configure}. */
        public Builder overrideWorkflowOptions(String workflowName, Consumer<WorkflowOptions.Builder> configurer) {
            overrides.merge(workflowName, configurer, Consumer::andThen);
            return this;
        }

        /** Reads values of a class that has been renamed or moved since they were stored. */
        public Builder typeAlias(String oldClassName, Class<?> type) {
            aliases.put(oldClassName, type);
            return this;
        }

        public Builder handlers(WorkflowHandler<?, ?>... more) {
            handlers.addAll(List.of(more));
            return this;
        }

        public Builder observer(WorkflowObserver observer) {
            observers.add(observer);
            return this;
        }

        public VardeWorkflows build() {
            return new VardeWorkflows(this);
        }
    }
}
