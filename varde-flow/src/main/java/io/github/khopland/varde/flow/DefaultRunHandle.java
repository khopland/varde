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

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * {@link RunHandle} reading the run from {@code varde.flow_run}. {@link #awaitOutcome} wakes on the run's finish
 * notification ({@link RunWatcher}) and re-reads the run at least every second.
 */
final class DefaultRunHandle<O> implements RunHandle<O> {

    private static final long FALLBACK_POLL_MS = 1_000;

    private final VardeFlows flows;
    private final WorkflowRef<?, O> workflow;
    private final UUID id;
    private final String businessKey;
    private final boolean created;

    DefaultRunHandle(VardeFlows flows, WorkflowRef<?, O> workflow, UUID id, String businessKey, boolean created) {
        this.flows = flows;
        this.workflow = workflow;
        this.id = id;
        this.businessKey = businessKey;
        this.created = created;
    }

    @Override
    public UUID id() {
        return id;
    }

    @Override
    public WorkflowRef<?, O> workflow() {
        return workflow;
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
    public <V> Optional<V> query(StateKey<V> key) {
        FlowRuntime rt = flows.runtime();
        CheckpointValues.Stored stored;
        try {
            stored = rt.flowStore().readState(id, key.name());
        } catch (SQLException e) {
            throw new VardeException("Failed to read state '" + key.name() + "' of run " + id, e);
        }
        if (stored == null) {
            return Optional.empty();
        }
        @SuppressWarnings("unchecked")
        V value = (V) rt.values().decode("state '" + key.name() + "'", stored,
            CheckpointValues.Declared.exact(key.valueType().type()), rt.engineCodecs());
        return Optional.ofNullable(value);
    }

    @Override
    public @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException {
        RunOutcome<O> outcome = awaitOutcome(timeout);
        return switch (outcome) {
            case RunOutcome.Completed<O> completed -> completed.output();
            case RunOutcome.Failed<O> failed ->
                throw new FlowFailedException("Run " + id + " of workflow '" + workflow.name() + "' failed: "
                    + failed.error(), outcome);
            case RunOutcome.Cancelled<O> cancelled ->
                throw new FlowFailedException("Run " + id + " of workflow '" + workflow.name() + "' was cancelled"
                    + (cancelled.reason() != null ? ": " + cancelled.reason() : ""), outcome);
            case RunOutcome.Terminated<O> terminated ->
                throw new FlowFailedException("Run " + id + " of workflow '" + workflow.name() + "' was terminated"
                    + (terminated.reason() != null ? ": " + terminated.reason() : ""), outcome);
        };
    }

    @Override
    public RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RunWatcher watcher = flows.runtime().watcher();
        while (true) {
            // Register before reading, so a finish between the read and the wait is not missed.
            CompletableFuture<Void> finished = watcher.register(id);
            try {
                RunOutcome<O> outcome = outcomeOf(read());
                if (outcome != null) {
                    return outcome;
                }
                long leftMs = (deadline - System.nanoTime()) / 1_000_000L;
                if (leftMs <= 0) {
                    throw new TimeoutException("Run " + id + " of workflow '" + workflow.name()
                        + "' did not finish within " + timeout + " (status " + status() + ")");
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
    public <S> SignalDelivery signal(SignalRef<S> signal, @Nullable S payload) {
        return flows.signal(id, signal, payload, null);
    }

    @Override
    public <S> SignalDelivery signal(SignalRef<S> signal, @Nullable S payload, String dedupKey) {
        return flows.signal(id, signal, payload, Objects.requireNonNull(dedupKey, "dedupKey"));
    }

    @Override
    public boolean cancel(@Nullable String reason) {
        return flows.cancel(id, reason);
    }

    private FlowStore.Result read() {
        try {
            FlowStore.Result result = flows.runtime().flowStore().readResult(id);
            if (result == null) {
                throw new VardeException("Run " + id + " of workflow '" + workflow.name() + "' does not exist (it may"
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
        return (O) rt.values().decode("output of workflow '" + workflow.name() + "'",
            new CheckpointValues.Stored(null, contentType, output),
            CheckpointValues.Declared.exact(workflow.outputType().type()), rt.engineCodecs());
    }

    @Override
    public String toString() {
        return "RunHandle[" + workflow.name() + "/" + businessKey + " " + id + "]";
    }
}
