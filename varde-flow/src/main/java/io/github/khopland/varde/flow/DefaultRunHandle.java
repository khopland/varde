package io.github.khopland.varde.flow;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * {@link RunHandle} reading the run from {@code varde.flow_run}. {@link #awaitOutcome} wakes on the run's finish
 * notification ({@link RunWatcher}) and re-reads the run at least every second.
 */
final class DefaultRunHandle<O> implements RunHandle<O> {

    private static final long FALLBACK_POLL_MS = 1_000;

    private final VardeFlows flows;
    private final WorkflowDescriptor<?, O> descriptor;
    private final UUID id;
    private final String businessKey;
    private final boolean created;

    DefaultRunHandle(VardeFlows flows, WorkflowDescriptor<?, O> descriptor, UUID id, String businessKey, boolean created) {
        this.flows = flows;
        this.descriptor = descriptor;
        this.id = id;
        this.businessKey = businessKey;
        this.created = created;
    }

    @Override
    public UUID id() {
        return id;
    }

    @Override
    public String workflowName() {
        return descriptor.name();
    }

    @Override
    public TypeRef<O> outputType() {
        return descriptor.outputType();
    }

    @Override
    public String businessKey() {
        return businessKey;
    }

    @Override
    public boolean created() {
        return created;
    }

    @Override
    public RunStatus status() {
        return read().status();
    }

    @Override
    public Optional<RunOutcome<O>> outcome() {
        return Optional.ofNullable(outcomeOf(read()));
    }

    @Override
    public <V> Optional<V> query(Class<V> stateType) {
        Objects.requireNonNull(stateType, "stateType");
        String stateName = SpecResolver.resolveName(stateType);
        FlowRuntime rt = flows.runtime();
        CheckpointValues.Stored stored;
        try {
            stored = rt.flowStore().readState(id, stateName);
        } catch (SQLException e) {
            throw new VardeException("Failed to read state '" + stateName + "' of run " + id, e);
        }
        if (stored == null) {
            return Optional.empty();
        }
        @SuppressWarnings("unchecked")
        V value = (V) rt.values().decode("state '" + stateName + "'", stored,
            CheckpointValues.Declared.exact(stateType), rt.engineCodecs());
        return Optional.ofNullable(value);
    }

    @Override
    public @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException {
        RunOutcome<O> outcome = awaitOutcome(timeout);
        return switch (outcome) {
            case RunOutcome.Completed<O> completed -> completed.output();
            case RunOutcome.Failed<O> failed ->
                throw new FlowFailedException("Run " + id + " of workflow '" + descriptor.name() + "' failed: "
                    + failed.error(), outcome);
            case RunOutcome.Cancelled<O> cancelled ->
                throw new FlowFailedException("Run " + id + " of workflow '" + descriptor.name() + "' was cancelled"
                    + (cancelled.reason() != null ? ": " + cancelled.reason() : ""), outcome);
            case RunOutcome.Terminated<O> terminated ->
                throw new FlowFailedException("Run " + id + " of workflow '" + descriptor.name() + "' was terminated"
                    + (terminated.reason() != null ? ": " + terminated.reason() : ""), outcome);
        };
    }

    @Override
    public RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException {
        long started = System.nanoTime();
        long timeoutNanos = TimeUnit.NANOSECONDS.convert(timeout); // caps at about 292 years
        RunWatcher watcher = flows.runtime().watcher();
        while (true) {
            CompletableFuture<Void> finished = watcher.register(id);
            try {
                FlowStore.Result run = read();
                RunOutcome<O> outcome = outcomeOf(run);
                if (outcome != null) {
                    return outcome;
                }
                long leftMs = (timeoutNanos - (System.nanoTime() - started)) / 1_000_000L;
                if (leftMs <= 0) {
                    throw new TimeoutException("Run " + id + " of workflow '" + descriptor.name()
                        + "' did not finish within " + timeout + " (status " + run.status() + ")");
                }
                try {
                    finished.get(Math.min(leftMs, FALLBACK_POLL_MS), TimeUnit.MILLISECONDS);
                } catch (TimeoutException | ExecutionException e) {
                    // poll again
                }
            } finally {
                watcher.unregister(id, finished);
            }
        }
    }

    @Override
    public SignalDelivery signal(Object payload) {
        return flows.signal(id, payload);
    }

    @Override
    public <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload) {
        return flows.signal(id, signalType, payload, null);
    }

    @Override
    public <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        return flows.signal(id, signalType, payload, dedupKey);
    }

    @Override
    public boolean cancel(@Nullable String reason) {
        return flows.cancel(id, reason);
    }

    private FlowStore.Result read() {
        try {
            FlowStore.Result result = flows.runtime().flowStore().readResult(id);
            if (result == null) {
                throw new VardeException("Run " + id + " of workflow '" + descriptor.name() + "' does not exist (it may"
                    + " have been pruned after its retention)");
            }
            return result;
        } catch (SQLException e) {
            throw new VardeException("Failed to read run " + id, e);
        }
    }

    private @Nullable RunOutcome<O> outcomeOf(FlowStore.Result result) {
        return switch (result.status()) {
            case COMPLETED -> new RunOutcome.Completed<>(decodeOutput(result));
            case FAILED -> new RunOutcome.Failed<>(result.error() != null
                ? result.error()
                : new FlowError(VardeException.class.getName(), "Run failed without a recorded error", null));
            case CANCELLED -> new RunOutcome.Cancelled<>(result.cancelReason());
            case TERMINATED -> new RunOutcome.Terminated<>(result.cancelReason());
            default -> null;
        };
    }

    @SuppressWarnings("unchecked")
    private @Nullable O decodeOutput(FlowStore.Result result) {
        String contentType = result.outputContentType();
        byte[] output = result.output();
        if (contentType == null || output == null) {
            return null;
        }
        FlowRuntime rt = flows.runtime();
        return (O) rt.values().decode("output of workflow '" + descriptor.name() + "'",
            new CheckpointValues.Stored(null, contentType, output),
            CheckpointValues.Declared.exact(descriptor.outputType().type()), rt.engineCodecs());
    }

    @Override
    public String toString() {
        return "RunHandle[" + descriptor.name() + "/" + businessKey + " " + id + "]";
    }
}
