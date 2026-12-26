package io.github.khopland.varde.workflow;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.RunStore.Found;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** A run of a workflow. Its methods read the database each time. */
@Experimental
public final class RunHandle<O> {

    private final WorkflowOperations operations;
    private final UUID id;
    private final String workflowName;
    private final TypeRef<O> outputType;
    private final String businessKey;
    private final boolean created;

    /** Signals and cancels with {@code operations}, so in the same transaction if they have one of the caller's. */
    RunHandle(WorkflowOperations operations, UUID id, String workflowName, TypeRef<O> outputType, String businessKey,
              boolean created) {
        this.operations = operations;
        this.id = id;
        this.workflowName = workflowName;
        this.outputType = outputType;
        this.businessKey = businessKey;
        this.created = created;
    }

    public UUID id() {
        return id;
    }

    public String workflowName() {
        return workflowName;
    }

    public String businessKey() {
        return businessKey;
    }

    /** Whether the call that returned this handle started the run. */
    public boolean created() {
        return created;
    }

    WorkflowOperations operations() {
        return operations;
    }

    public RunStatus status() {
        return find().info().status();
    }

    private Found find() {
        Found run = operations.store().find(id);
        if (run == null) {
            throw new VardeException("Workflow run " + id + " does not exist");
        }
        return run;
    }

    /** How the run ended, if it has. */
    @SuppressWarnings("unchecked")
    public Optional<RunOutcome<O>> outcome() {
        Found run = find();
        Object output = run.output() == null ? null
            : operations.engine().values().decode("output of run " + id, run.output(), outputType.type());
        return Optional.ofNullable(RunOutcome.of(run.info().status(), (O) output, run.info().error(), run.info().cancelReason()));
    }

    /** What the run has published last of this type. */
    public <V> Optional<V> query(Class<V> stateType) {
        List<RunRow> runs = operations.store().load(List.of(id));
        Entry state = runs.isEmpty() ? null
            : runs.getFirst().journal().get(Journal.statePath(SpecResolver.resolveName(stateType)));
        return state == null || state.value() == null ? Optional.empty() : Optional.ofNullable(
            stateType.cast(operations.engine().values().decode("state of run " + id, state.value(), stateType)));
    }

    public SignalDelivery signal(Object payload) {
        return signal(WorkflowOperations.typeOf(payload), payload, null);
    }

    public <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload) {
        return signal(signalType, payload, null);
    }

    public <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload, @Nullable String dedupKey) {
        return operations.deliver(id, workflowName, operations.signal(signalType, payload, dedupKey));
    }

    public boolean cancel() {
        return cancel(null);
    }

    /** Asks the run to stop, see {@link WorkflowOperations#cancel(UUID, String)}. */
    public boolean cancel(@Nullable String reason) {
        return operations.cancel(id, reason);
    }

    /** Waits for the result. Throws {@link WorkflowFailedException} if the run does not complete. */
    public @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException {
        RunOutcome<O> outcome = awaitOutcome(timeout);
        if (outcome instanceof RunOutcome.Completed<O>(O output)) {
            return output;
        }
        throw new WorkflowFailedException(id, outcome);
    }

    public RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException {
        Checks.notNegative(timeout, "timeout");
        RunWatcher watcher = operations.engine().watcher;
        CompletableFuture<Void> end = watcher.watch(id);
        try {
            Optional<RunOutcome<O>> outcome = outcome();
            if (outcome.isEmpty()) {
                end.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
                outcome = outcome();
            }
            return outcome.orElseThrow(() -> new IllegalStateException(this + " was reopened"));
        } catch (TimeoutException e) {
            throw new TimeoutException("Timed out waiting for " + this + " after " + timeout);
        } catch (ExecutionException e) {
            throw new IllegalStateException(e);
        } finally {
            watcher.unwatch(id);
        }
    }

    @Override
    public String toString() {
        return "RunHandle[" + workflowName + "/" + businessKey + " id=" + id + "]";
    }
}
