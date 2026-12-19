package io.github.khopland.varde.workflow;

import java.sql.Connection;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable producer handle bound to a {@link VardeWorkflows} instance and a typed workflow,
 * obtained via {@link VardeWorkflows#workflow(Class)}.
 *
 * <p>When {@link #start} is called inside an active {@link TopicScope} (outside a running workflow),
 * the workflow start is automatically staged on the current task's commit hook so the {@code workflow_run}
 * row and its driver task commit atomically with the task and inherit lineage.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public final class WorkflowClient<I, O> {

    private final VardeWorkflows workflows;
    private final WorkflowDescriptor<I, O> descriptor;

    WorkflowClient(VardeWorkflows workflows, WorkflowDescriptor<I, O> descriptor) {
        this.workflows = Objects.requireNonNull(workflows, "workflows");
        this.descriptor = Objects.requireNonNull(descriptor, "descriptor");
    }

    public String name() { return descriptor.name(); }
    public TypeRef<I> inputType() { return descriptor.inputType(); }
    public TypeRef<O> outputType() { return descriptor.outputType(); }
    public VardeWorkflows workflows() { return workflows; }

    WorkflowDescriptor<I, O> descriptor() {
        return descriptor;
    }

    public @Nullable RunHandle<O> start(String businessKey, @Nullable I input) {
        return start(businessKey, input, StartOptions.defaults());
    }

    public @Nullable RunHandle<O> start(String businessKey, @Nullable I input, StartOptions options) {
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(options, "options");
        if (!WorkflowScope.isInWorkflow()) {
            Task<?> current = TopicScope.current();
            if (current != null) {
                workflows.stageStartOnTask(current, descriptor, businessKey, input, options);
                return null;
            }
        }
        return workflows.start(descriptor, businessKey, input, options);
    }

    public @Nullable RunHandle<O> start(@Nullable I input) {
        return start(UUID.randomUUID().toString(), input, StartOptions.defaults());
    }

    public @Nullable RunHandle<O> start(@Nullable I input, StartOptions options) {
        return start(UUID.randomUUID().toString(), input, options);
    }

    public void sameKey(@Nullable I input) {
        sameKey(input, StartOptions.defaults());
    }

    public void sameKey(@Nullable I input, StartOptions options) {
        Task<?> current = TopicScope.requireCurrent();
        workflows.stageStartOnTask(current, descriptor, current.identifier(), input,
            Objects.requireNonNull(options, "options"));
    }

    public Optional<RunHandle<O>> run(UUID runId) {
        return workflows.run(descriptor, runId);
    }

    public Optional<RunHandle<O>> run(String businessKey) {
        return workflows.run(descriptor, businessKey);
    }

    public Optional<RunStatus> status(UUID runId) {
        return run(runId).map(RunHandle::status);
    }

    public Optional<RunStatus> status(String businessKey) {
        return run(businessKey).map(RunHandle::status);
    }

    @SuppressWarnings("unchecked")
    public SignalDelivery signal(String businessKey, Object payload) {
        Objects.requireNonNull(payload, "payload");
        return workflows.signal(descriptor, businessKey, (Class<Object>) payload.getClass(), payload, null);
    }

    public <S> SignalDelivery signal(String businessKey, Class<S> signalType, @Nullable S payload) {
        return workflows.signal(descriptor, businessKey, signalType, payload, null);
    }

    public <S> SignalDelivery signal(String businessKey, Class<S> signalType, @Nullable S payload,
                                     @Nullable String dedupKey) {
        return workflows.signal(descriptor, businessKey, signalType, payload, dedupKey);
    }

    public SignalDelivery signal(UUID runId, Object payload) {
        return workflows.signal(runId, payload);
    }

    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
        return workflows.signal(runId, signalType, payload, null);
    }

    public <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        return workflows.signal(runId, signalType, payload, dedupKey);
    }

    public boolean cancel(UUID runId) {
        return workflows.cancel(runId, null);
    }

    public boolean cancel(UUID runId, @Nullable String reason) {
        return workflows.cancel(runId, reason);
    }

    public boolean cancel(String businessKey) {
        return cancel(businessKey, null);
    }

    public boolean cancel(String businessKey, @Nullable String reason) {
        return workflows.cancel(descriptor, businessKey, reason);
    }

    public ConnectionClient<I, O> on(Connection connection) {
        return new ConnectionClient<>(workflows, descriptor, connection);
    }

    public TaskStarter<I, O> from(Task<?> task) {
        return new TaskStarter<>(workflows, descriptor, Objects.requireNonNull(task, "task"));
    }

    public static final class ConnectionClient<I, O> {
        private final VardeWorkflows workflows;
        private final WorkflowDescriptor<I, O> descriptor;
        private final Connection connection;
        private final VardeWorkflows.TxClient txClient;

        ConnectionClient(VardeWorkflows workflows, WorkflowDescriptor<I, O> descriptor, Connection connection) {
            this.workflows = workflows;
            this.descriptor = descriptor;
            this.connection = Objects.requireNonNull(connection, "connection");
            this.txClient = workflows.on(connection);
        }

        public RunHandle<O> start(String businessKey, @Nullable I input) {
            return start(businessKey, input, StartOptions.defaults());
        }

        public RunHandle<O> start(String businessKey, @Nullable I input, StartOptions options) {
            return workflows.startOnConnection(connection, txClient, descriptor, businessKey, input, options);
        }

        public void afterCommit() {
            txClient.afterCommit();
        }
    }

    public static final class TaskStarter<I, O> {
        private final VardeWorkflows workflows;
        private final WorkflowDescriptor<I, O> descriptor;
        private final Task<?> task;

        TaskStarter(VardeWorkflows workflows, WorkflowDescriptor<I, O> descriptor, Task<?> task) {
            this.workflows = workflows;
            this.descriptor = descriptor;
            this.task = task;
        }

        public void start(String businessKey, @Nullable I input) {
            start(businessKey, input, StartOptions.defaults());
        }

        public void start(String businessKey, @Nullable I input, StartOptions options) {
            workflows.stageStartOnTask(task, descriptor, businessKey, input, options);
        }

        public void sameKey(@Nullable I input) {
            start(task.identifier(), input, StartOptions.defaults());
        }
    }
}
