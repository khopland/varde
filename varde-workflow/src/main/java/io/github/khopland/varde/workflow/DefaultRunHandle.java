package io.github.khopland.varde.workflow;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/** Default {@link RunHandle} backed by {@link VardeWorkflows}. */
final class DefaultRunHandle<O> implements RunHandle<O> {

    private static final long RECHECK_MS = 1_000L;

    private final VardeWorkflows workflows;
    private final UUID id;
    private final String workflowName;
    private final TypeRef<O> outputType;
    private final String businessKey;
    private final boolean created;

    DefaultRunHandle(
        VardeWorkflows workflows,
        UUID id,
        String workflowName,
        TypeRef<O> outputType,
        String businessKey,
        boolean created
    ) {
        this.workflows = Objects.requireNonNull(workflows, "workflows");
        this.id = Objects.requireNonNull(id, "id");
        this.workflowName = Objects.requireNonNull(workflowName, "workflowName");
        this.outputType = Objects.requireNonNull(outputType, "outputType");
        this.businessKey = Objects.requireNonNull(businessKey, "businessKey");
        this.created = created;
    }

    @Override public UUID id() { return id; }
    @Override public String workflowName() { return workflowName; }
    @Override public TypeRef<O> outputType() { return outputType; }
    @Override public String businessKey() { return businessKey; }
    @Override public boolean created() { return created; }

    @Override
    public RunStatus status() {
        WorkflowStore.Result result = readResult();
        if (result == null) {
            throw new VardeException("Workflow run " + id + " does not exist");
        }
        return result.status();
    }

    @Override
    public Optional<RunOutcome<O>> outcome() {
        WorkflowStore.Result result = readResult();
        if (result == null || !result.status().isTerminal()) {
            return Optional.empty();
        }
        return Optional.of(toOutcome(result));
    }

    @Override
    @SuppressWarnings("unchecked")
    public <V> Optional<V> query(Class<V> stateType) {
        Objects.requireNonNull(stateType, "stateType");
        String stateKey = SpecResolver.resolveName(stateType);
        WorkflowRuntime rt = workflows.runtime();
        try {
            WorkflowStore.StoredState st = rt.store().readState(id, stateKey);
            if (st == null) {
                return Optional.empty();
            }
            PayloadCodec<Object> codec = (PayloadCodec<Object>) rt.engineCodecs().codecFor(TypeRef.of(stateType));
            if (codec == null) {
                throw new CheckpointException("No PayloadCodec registered for state type " + stateType.getName());
            }
            return Optional.ofNullable(stateType.cast(codec.decode(st.payload())));
        } catch (SQLException e) {
            throw new VardeException("Failed to query state '" + stateKey + "' of run " + id, e);
        }
    }

    @Override
    public SignalDelivery signal(Object payload) {
        return workflows.signal(id, payload);
    }

    @Override
    public <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload) {
        return workflows.signal(id, signalType, payload);
    }

    @Override
    public <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        return workflows.signal(id, signalType, payload, dedupKey);
    }

    @Override
    public boolean cancel(@Nullable String reason) {
        return workflows.cancel(id, reason);
    }

    @Override
    public @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException {
        RunOutcome<O> out = awaitOutcome(timeout);
        return switch (out) {
            case RunOutcome.Completed<O>(O value) -> value;
            case RunOutcome.Failed<O>(WorkflowError err) ->
                throw new WorkflowFailedException(id, RunStatus.FAILED, err, null);
            case RunOutcome.Cancelled<O>(String reason) ->
                throw new WorkflowFailedException(id, RunStatus.CANCELLED, null, reason);
            case RunOutcome.Terminated<O>(String reason) ->
                throw new WorkflowFailedException(id, RunStatus.TERMINATED, null, reason);
        };
    }

    @Override
    public RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        RunWatcher watcher = workflows.runtime().watcher();
        while (true) {
            Optional<RunOutcome<O>> current = outcome();
            if (current.isPresent()) {
                return current.get();
            }
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMs <= 0L) {
                throw new TimeoutException("Timed out waiting for workflow run " + id + " after " + timeout);
            }
            CompletableFuture<Void> signal = watcher.register(id);
            try {
                // Re-check after registering to avoid lost notifications
                current = outcome();
                if (current.isPresent()) {
                    return current.get();
                }
                long waitMs = Math.min(remainingMs, RECHECK_MS);
                try {
                    signal.get(waitMs, TimeUnit.MILLISECONDS);
                } catch (TimeoutException _) {
                    // periodic recheck
                } catch (java.util.concurrent.ExecutionException _) {
                    // ignore
                }
            } finally {
                watcher.unregister(id, signal);
            }
        }
    }

    private WorkflowStore.@Nullable Result readResult() {
        try {
            return workflows.runtime().store().readResult(id);
        } catch (SQLException e) {
            throw new VardeException("Failed to read workflow run " + id, e);
        }
    }

    @SuppressWarnings("unchecked")
    private RunOutcome<O> toOutcome(WorkflowStore.Result result) {
        return switch (result.status()) {
            case COMPLETED -> {
                O decoded = null;
                if (result.outputContentType() != null && result.outputPayload() != null) {
                    WorkflowRuntime rt = workflows.runtime();
                    decoded = (O) rt.values().decode(
                        "output of workflow '" + workflowName + "'",
                        new CheckpointValues.Stored(null, result.outputContentType(), result.outputPayload()),
                        CheckpointValues.Declared.exact(outputType.type()),
                        rt.engineCodecs()
                    );
                }
                yield new RunOutcome.Completed<>(decoded);
            }
            case FAILED -> new RunOutcome.Failed<>(
                result.error() != null ? result.error() : new WorkflowError("WorkflowFailure", "Workflow failed", null));
            case CANCELLED -> new RunOutcome.Cancelled<>(result.cancelReason());
            case TERMINATED -> new RunOutcome.Terminated<>(result.cancelReason());
            default -> throw new IllegalStateException("Non-terminal status: " + result.status());
        };
    }

    @Override
    public String toString() {
        return "RunHandle[" + workflowName + "/" + businessKey + " id=" + id + "]";
    }
}
