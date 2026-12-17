package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable producer handle bound to a {@link VardeFlows} instance and a typed workflow,
 * obtained via {@link VardeFlows#workflow(Class)}.
 *
 * <p>When {@link #start} is called inside an active {@link TopicScope} (outside a running {@link Flow}),
 * the workflow start is automatically staged on the current task's commit hook so the {@code flow_run} row
 * and its driver task commit atomically with the task and inherit {@code parentId}/{@code rootId} lineage.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public final class Workflow<I, O> {

    private final VardeFlows flows;
    private final WorkflowDescriptor<I, O> descriptor;

    Workflow(VardeFlows flows, WorkflowDescriptor<I, O> descriptor) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.descriptor = Objects.requireNonNull(descriptor, "descriptor");
    }

    public String name() {
        return descriptor.name();
    }

    public TypeRef<I> inputType() {
        return descriptor.inputType();
    }

    public TypeRef<O> outputType() {
        return descriptor.outputType();
    }

    public VardeFlows flows() {
        return flows;
    }

    WorkflowDescriptor<I, O> descriptor() {
        return descriptor;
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
                flows.stageStartOnTask(current, descriptor, businessKey, input, options);
                return null;
            }
        }
        return flows.start(descriptor, businessKey, input, options);
    }

    /** Starts a run with an auto-generated UUID business key and default {@link StartOptions}. */
    public @Nullable RunHandle<O> start(@Nullable I input) {
        return start(UUID.randomUUID().toString(), input, StartOptions.defaults());
    }

    /** Starts a run with an auto-generated UUID business key and {@code options}. */
    public @Nullable RunHandle<O> start(@Nullable I input, StartOptions options) {
        return start(UUID.randomUUID().toString(), input, options);
    }

    /** Inside an active {@link TopicScope}, stages a start reusing the current task's identifier as business key. */
    public void sameKey(@Nullable I input) {
        sameKey(input, StartOptions.defaults());
    }

    /** Inside an active {@link TopicScope}, stages a start reusing the current task's identifier with {@code options}. */
    public void sameKey(@Nullable I input, StartOptions options) {
        Task<?> current = TopicScope.requireCurrent();
        flows.stageStartOnTask(current, descriptor, current.identifier(), input, Objects.requireNonNull(options, "options"));
    }

    // -----------------------------------------------------------------------
    // Lookup, status, signals, cancellation
    // -----------------------------------------------------------------------

    /** The run {@code runId} of this workflow, or empty if there is none. */
    public Optional<RunHandle<O>> run(UUID runId) {
        return flows.run(descriptor, runId);
    }

    /** The newest run of this workflow for {@code businessKey}, or empty if there is none. */
    public Optional<RunHandle<O>> run(String businessKey) {
        return flows.run(descriptor, businessKey);
    }

    /** The current status of {@code runId} if it belongs to this workflow, or empty if missing. */
    public Optional<RunStatus> status(UUID runId) {
        return run(runId).map(RunHandle::status);
    }

    /** The current status of the newest run for {@code businessKey}, or empty if missing. */
    public Optional<RunStatus> status(String businessKey) {
        return run(businessKey).map(RunHandle::status);
    }

    /** Sends a non-null signal {@code payload} to the newest open run for {@code businessKey}. */
    public SignalDelivery signal(String businessKey, Object payload) {
        Objects.requireNonNull(payload, "payload");
        @SuppressWarnings("unchecked")
        Class<Object> type = (Class<Object>) payload.getClass();
        return flows.signal(descriptor, businessKey, type, payload, null);
    }

    /** Sends {@code signalType} to the newest open run for {@code businessKey}. */
    public <S> SignalDelivery signal(String businessKey, Class<S> signalType, @Nullable S payload) {
        return flows.signal(descriptor, businessKey, signalType, payload, null);
    }

    /** Sends {@code signalType} with {@code dedupKey} to the newest open run for {@code businessKey}. */
    public <S> SignalDelivery signal(String businessKey, Class<S> signalType, @Nullable S payload,
                                     @Nullable String dedupKey) {
        return flows.signal(descriptor, businessKey, signalType, payload, dedupKey);
    }

    /** Sends a non-null signal {@code payload} to run {@code runId}. */
    public SignalDelivery signal(UUID runId, Object payload) {
        return flows.signal(runId, payload);
    }

    /** Sends {@code signalType} to run {@code runId}. */
    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
        return flows.signal(runId, signalType, payload, null);
    }

    /** Sends {@code signalType} with {@code dedupKey} to run {@code runId}. */
    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        return flows.signal(runId, signalType, payload, dedupKey);
    }

    /** Requests cancellation of run {@code runId}. */
    public boolean cancel(UUID runId) {
        return flows.cancel(runId, null);
    }

    /** Requests cancellation of run {@code runId} with {@code reason}. */
    public boolean cancel(UUID runId, @Nullable String reason) {
        return flows.cancel(runId, reason);
    }

    /** Requests cancellation of the newest open run for {@code businessKey}. */
    public boolean cancel(String businessKey) {
        return cancel(businessKey, null);
    }

    /** Requests cancellation of the newest open run for {@code businessKey} with {@code reason}. */
    public boolean cancel(String businessKey, @Nullable String reason) {
        return flows.cancel(descriptor, businessKey, reason);
    }

    // -----------------------------------------------------------------------
    // Explicit connection & task clients
    // -----------------------------------------------------------------------

    /** Returns a client bound explicitly to {@code connection} (caller commits). Never stages on {@link TopicScope}. */
    public ConnectionClient<I, O> on(Connection connection) {
        return new ConnectionClient<>(flows, descriptor, connection);
    }

    /** Returns a starter that stages workflow starts directly on {@code task} without relying on {@link TopicScope}. */
    public TaskStarter<I, O> from(Task<?> task) {
        return new TaskStarter<>(flows, descriptor, Objects.requireNonNull(task, "task"));
    }

    @Override
    public String toString() {
        return "Workflow[" + descriptor.name() + "]";
    }

    /** Workflow-scoped client bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionClient<I, O> {
        private final VardeFlows flows;
        private final WorkflowDescriptor<I, O> descriptor;
        private final Connection connection;
        private final VardeFlows.TxClient delegate;

        private ConnectionClient(VardeFlows flows, WorkflowDescriptor<I, O> descriptor, Connection connection) {
            this.flows = flows;
            this.descriptor = descriptor;
            this.connection = Objects.requireNonNull(connection, "connection");
            this.delegate = flows.on(this.connection);
        }

        public RunHandle<O> start(String businessKey, @Nullable I input) {
            return start(businessKey, input, StartOptions.defaults());
        }

        public RunHandle<O> start(String businessKey, @Nullable I input, StartOptions options) {
            return flows.startOnConnection(connection, delegate, descriptor, businessKey, input, options);
        }

        public RunHandle<O> start(@Nullable I input) {
            return start(UUID.randomUUID().toString(), input, StartOptions.defaults());
        }

        public RunHandle<O> start(@Nullable I input, StartOptions options) {
            return start(UUID.randomUUID().toString(), input, options);
        }

        public SignalDelivery signal(UUID runId, Object payload) {
            return delegate.signal(runId, payload);
        }

        public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
            return delegate.signal(runId, signalType, payload);
        }

        public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload,
                                         @Nullable String dedupKey) {
            return delegate.signal(runId, signalType, payload, dedupKey);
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

    /** Workflow-scoped starter that stages workflow starts explicitly on a given {@link Task}. */
    public static final class TaskStarter<I, O> {
        private final VardeFlows flows;
        private final WorkflowDescriptor<I, O> descriptor;
        private final Task<?> task;

        private TaskStarter(VardeFlows flows, WorkflowDescriptor<I, O> descriptor, Task<?> task) {
            this.flows = flows;
            this.descriptor = descriptor;
            this.task = task;
        }

        public void start(String businessKey, @Nullable I input) {
            start(businessKey, input, StartOptions.defaults());
        }

        public void start(String businessKey, @Nullable I input, StartOptions options) {
            flows.stageStartOnTask(task, descriptor, businessKey, input, options);
        }

        public void start(@Nullable I input) {
            start(UUID.randomUUID().toString(), input, StartOptions.defaults());
        }

        public void start(@Nullable I input, StartOptions options) {
            start(UUID.randomUUID().toString(), input, options);
        }

        public void sameKey(@Nullable I input) {
            start(task.identifier(), input, StartOptions.defaults());
        }

        public void sameKey(@Nullable I input, StartOptions options) {
            start(task.identifier(), input, options);
        }

        public void signal(String businessKey, Object payload) {
            Objects.requireNonNull(payload, "payload");
            @SuppressWarnings("unchecked")
            Class<Object> type = (Class<Object>) payload.getClass();
            signal(businessKey, type, payload, null);
        }

        public <S> void signal(String businessKey, Class<S> signalType, @Nullable S payload) {
            signal(businessKey, signalType, payload, null);
        }

        public <S> void signal(String businessKey, Class<S> signalType, @Nullable S payload,
                               @Nullable String dedupKey) {
            flows.stageSignalOnTask(task, descriptor, businessKey, signalType, payload, dedupKey);
        }
    }
}
