package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeBinding;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable handle bound to a {@link VardeFlows} instance and a typed workflow.
 *
 * <p>Obtained via {@link VardeFlows#workflow(String, Class, Class)} without requiring a handler up front,
 * which allows producers (such as controllers or topic handlers) to inject a {@code Workflow<I, O>} while
 * handlers are mounted separately via {@link #handle(WorkflowHandler)}.
 *
 * <p>When {@link #start} is called inside an active {@link TopicScope} (outside a running {@link Flow},
 * for example inside a {@link io.github.khopland.varde.TaskHandler} or
 * {@link io.github.khopland.varde.steps.Pipeline} {@code withEach} step), the workflow start is
 * automatically staged on the current task's commit hook so the {@code flow_run} row and its driver task
 * commit atomically with the task and inherit {@code parentId}/{@code rootId} lineage.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public final class Workflow<I, O> {

    private final VardeFlows flows;
    private final WorkflowRef<I, O> ref;
    private final WorkflowOptions options;

    Workflow(VardeFlows flows, WorkflowRef<I, O> ref, WorkflowOptions options) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.ref = Objects.requireNonNull(ref, "ref");
        this.options = Objects.requireNonNull(options, "options");
    }

    public String name() {
        return ref.name();
    }

    public TypeRef<I> inputType() {
        return ref.inputType();
    }

    public TypeRef<O> outputType() {
        return ref.outputType();
    }

    public WorkflowRef<I, O> ref() {
        return ref;
    }

    public WorkflowOptions options() {
        return options;
    }

    public VardeFlows flows() {
        return flows;
    }

    /** Returns a handle for the same workflow configured with {@code options}. */
    public Workflow<I, O> withOptions(WorkflowOptions options) {
        return new Workflow<>(flows, ref, Objects.requireNonNull(options, "options"));
    }

    /** Returns a handle for the same workflow with options customized from this handle's current options. */
    public Workflow<I, O> withOptions(Consumer<WorkflowOptions.Builder> configurer) {
        Objects.requireNonNull(configurer, "configurer");
        WorkflowOptions.Builder builder = options.toBuilder();
        configurer.accept(builder);
        return new Workflow<>(flows, ref, builder.build());
    }

    // -----------------------------------------------------------------------
    // Starting runs (TopicScope-aware)
    // -----------------------------------------------------------------------

    /**
     * Starts a run for {@code businessKey} with default {@link StartOptions}.
     *
     * @return the {@link RunHandle} for a direct start, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable RunHandle<O> start(String businessKey, @Nullable I input) {
        return start(businessKey, input, StartOptions.defaults());
    }

    /**
     * Starts a run for {@code businessKey} with {@code options}.
     *
     * @return the {@link RunHandle} for a direct start, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable RunHandle<O> start(String businessKey, @Nullable I input, StartOptions options) {
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        if (!FlowScope.isInFlow()) {
            Task<?> current = TopicScope.current();
            if (current != null) {
                flows.stageStartOnTask(current, ref, businessKey, input, options);
                return null;
            }
        }
        return flows.start(ref, businessKey, input, options);
    }

    /**
     * Starts a run with an auto-generated UUID business key and default {@link StartOptions}.
     *
     * @return the {@link RunHandle} for a direct start, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable RunHandle<O> start(@Nullable I input) {
        return start(UUID.randomUUID().toString(), input, StartOptions.defaults());
    }

    /**
     * Starts a run with an auto-generated UUID business key and {@code options}.
     *
     * @return the {@link RunHandle} for a direct start, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable RunHandle<O> start(@Nullable I input, StartOptions options) {
        return start(UUID.randomUUID().toString(), input, options);
    }

    /**
     * Inside an active {@link TopicScope}, stages a start of this workflow reusing the current task's
     * {@link Task#identifier()} as the business key.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    public void sameKey(@Nullable I input) {
        sameKey(input, StartOptions.defaults());
    }

    /**
     * Inside an active {@link TopicScope}, stages a start of this workflow reusing the current task's
     * {@link Task#identifier()} as the business key with {@code options}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    public void sameKey(@Nullable I input, StartOptions options) {
        Task<?> current = TopicScope.requireCurrent();
        flows.stageStartOnTask(current, ref, current.identifier(), input, Objects.requireNonNull(options, "options"));
    }

    // -----------------------------------------------------------------------
    // Lookup, status, signals, cancellation
    // -----------------------------------------------------------------------

    /** The run {@code runId} of this workflow, or empty if there is none. */
    public Optional<RunHandle<O>> run(UUID runId) {
        return flows.run(ref, runId);
    }

    /** The newest run of this workflow for {@code businessKey}, or empty if there is none. */
    public Optional<RunHandle<O>> run(String businessKey) {
        return flows.run(ref, businessKey);
    }

    /** The current status of {@code runId} if it belongs to this workflow, or empty if missing. */
    public Optional<RunStatus> status(UUID runId) {
        return run(runId).map(RunHandle::status);
    }

    /** The current status of the newest run for {@code businessKey}, or empty if missing. */
    public Optional<RunStatus> status(String businessKey) {
        return run(businessKey).map(RunHandle::status);
    }

    /** Sends {@code signal} to the newest open run of this workflow for {@code businessKey}. */
    public <S> SignalDelivery signal(String businessKey, SignalRef<S> signal, @Nullable S payload) {
        return flows.signal(ref, businessKey, signal, payload, null);
    }

    /** Sends {@code signal} with {@code dedupKey} to the newest open run of this workflow for {@code businessKey}. */
    public <S> SignalDelivery signal(String businessKey, SignalRef<S> signal, @Nullable S payload,
                                     @Nullable String dedupKey) {
        return flows.signal(ref, businessKey, signal, payload, dedupKey);
    }

    /** Sends {@code signal} to run {@code runId}. */
    public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload) {
        return flows.signal(runId, signal, payload, null);
    }

    /** Sends {@code signal} with {@code dedupKey} to run {@code runId}. */
    public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload, @Nullable String dedupKey) {
        return flows.signal(runId, signal, payload, dedupKey);
    }

    /** Requests cancellation of run {@code runId}. */
    public boolean cancel(UUID runId) {
        return flows.cancel(runId, null);
    }

    /** Requests cancellation of run {@code runId} with {@code reason}. */
    public boolean cancel(UUID runId, @Nullable String reason) {
        return flows.cancel(runId, reason);
    }

    /** Requests cancellation of the newest open run of this workflow for {@code businessKey}. */
    public boolean cancel(String businessKey) {
        return cancel(businessKey, null);
    }

    /** Requests cancellation of the newest open run of this workflow for {@code businessKey} with {@code reason}. */
    public boolean cancel(String businessKey, @Nullable String reason) {
        return flows.cancel(ref, businessKey, reason);
    }

    // -----------------------------------------------------------------------
    // Explicit connection & task clients
    // -----------------------------------------------------------------------

    /**
     * Returns a client bound explicitly to {@code connection} (caller commits). Never stages on
     * {@link TopicScope}.
     */
    public ConnectionClient<I, O> on(Connection connection) {
        return new ConnectionClient<>(ref, flows.on(Objects.requireNonNull(connection, "connection")));
    }

    /**
     * Returns a starter that stages workflow starts directly on {@code task} without relying on
     * thread-bound {@link TopicScope} (useful in {@link io.github.khopland.varde.BatchHandler}s or
     * thread-hopping contexts such as Kotlin coroutines).
     */
    public TaskStarter<I, O> from(Task<?> task) {
        return new TaskStarter<>(flows, ref, Objects.requireNonNull(task, "task"));
    }

    // -----------------------------------------------------------------------
    // Handler binding (separated from handle creation)
    // -----------------------------------------------------------------------

    /** Mounts {@code handler} for this workflow using this handle's {@link #options()}. */
    public VardeBinding handle(WorkflowHandler<I, O> handler) {
        return handle(options, handler);
    }

    /** Mounts {@code handler} for this workflow with explicit {@code options}. */
    public VardeBinding handle(WorkflowOptions options, WorkflowHandler<I, O> handler) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        WorkflowDefinition<I, O> def = new WorkflowDefinition<>(ref, options, handler);
        flows.mountWorkflow(def);
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                flows.unmountWorkflow(ref.name(), null);
            }
        };
    }

    @Override
    public String toString() {
        return "Workflow[" + ref.name() + "]";
    }

    // -----------------------------------------------------------------------
    // Explicit JDBC-connection client
    // -----------------------------------------------------------------------

    /** Workflow-scoped client bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionClient<I, O> {
        private final WorkflowRef<I, O> ref;
        private final VardeFlows.TxClient delegate;

        private ConnectionClient(WorkflowRef<I, O> ref, VardeFlows.TxClient delegate) {
            this.ref = ref;
            this.delegate = delegate;
        }

        public RunHandle<O> start(String businessKey, @Nullable I input) {
            return delegate.start(ref, businessKey, input);
        }

        public RunHandle<O> start(String businessKey, @Nullable I input, StartOptions options) {
            return delegate.start(ref, businessKey, input, options);
        }

        public RunHandle<O> start(@Nullable I input) {
            return delegate.start(ref, UUID.randomUUID().toString(), input);
        }

        public RunHandle<O> start(@Nullable I input, StartOptions options) {
            return delegate.start(ref, UUID.randomUUID().toString(), input, options);
        }

        public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload) {
            return delegate.signal(runId, signal, payload);
        }

        public <S> SignalDelivery signal(UUID runId, SignalRef<S> signal, @Nullable S payload,
                                         @Nullable String dedupKey) {
            return delegate.signal(runId, signal, payload, dedupKey);
        }

        public boolean cancel(UUID runId) {
            return delegate.cancel(runId);
        }

        public boolean cancel(UUID runId, @Nullable String reason) {
            return delegate.cancel(runId, reason);
        }

        /** Wakes workers after the caller commits the connection. */
        public void afterCommit() {
            delegate.afterCommit();
        }
    }

    // -----------------------------------------------------------------------
    // Explicit task-staged starter (escape hatch for thread-hopping contexts)
    // -----------------------------------------------------------------------

    /** Workflow-scoped starter that stages workflow starts explicitly on a given {@link Task}. */
    public static final class TaskStarter<I, O> {
        private final VardeFlows flows;
        private final WorkflowRef<I, O> ref;
        private final Task<?> task;

        private TaskStarter(VardeFlows flows, WorkflowRef<I, O> ref, Task<?> task) {
            this.flows = flows;
            this.ref = ref;
            this.task = task;
        }

        public void start(String businessKey, @Nullable I input) {
            start(businessKey, input, StartOptions.defaults());
        }

        public void start(String businessKey, @Nullable I input, StartOptions options) {
            flows.stageStartOnTask(task, ref, businessKey, input, options);
        }

        public void start(@Nullable I input) {
            start(UUID.randomUUID().toString(), input, StartOptions.defaults());
        }

        public void start(@Nullable I input, StartOptions options) {
            start(UUID.randomUUID().toString(), input, options);
        }

        /** Stages a workflow start reusing {@code task.identifier()} as the business key. */
        public void sameKey(@Nullable I input) {
            start(task.identifier(), input, StartOptions.defaults());
        }

        /** Stages a workflow start reusing {@code task.identifier()} as the business key with {@code options}. */
        public void sameKey(@Nullable I input, StartOptions options) {
            start(task.identifier(), input, options);
        }

        /** Stages a signal to the newest open run of this workflow for {@code businessKey}. */
        public <S> void signal(String businessKey, SignalRef<S> signal, @Nullable S payload) {
            signal(businessKey, signal, payload, null);
        }

        /** Stages a signal with {@code dedupKey} to the newest open run of this workflow for {@code businessKey}. */
        public <S> void signal(String businessKey, SignalRef<S> signal, @Nullable S payload,
                               @Nullable String dedupKey) {
            flows.stageSignalOnTask(task, ref, businessKey, signal, payload, dedupKey);
        }
    }
}
