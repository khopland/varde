package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * A started workflow run, returned by {@link VardeFlows#start} and {@link VardeFlows#run}.
 *
 * @param <O> workflow output type
 */
public interface RunHandle<O> {

    UUID id();

    /** Persisted name of the workflow this run belongs to. */
    String workflowName();

    /** Output type of this workflow. */
    TypeRef<O> outputType();

    String businessKey();

    /**
     * True if the call that returned this handle started the run; false if it returned a run that already claimed
     * the business key (see {@link KeyUniqueness}), or if the handle was looked up.
     */
    boolean created();

    /** The run's current status, read from the database. */
    RunStatus status();

    /** How the run ended, or empty while it has not finished. */
    Optional<RunOutcome<O>> outcome();

    /** The value last published under {@code stateType} with {@link Flow#publish}, or empty. */
    <V> Optional<V> query(Class<V> stateType);

    /** Sends a non-null signal {@code payload} (keyed by {@code payload.getClass()}) to this run. */
    SignalDelivery signal(Object payload);

    /** Sends a signal of {@code signalType} (allowing {@code null} or interface types) to this run. */
    <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload);

    /** Sends a signal of {@code signalType} once per {@code dedupKey} to this run. */
    <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload, @Nullable String dedupKey);

    /** Requests cancellation of this run; see {@link VardeFlows#cancel(UUID, String)}. */
    default boolean cancel() {
        return cancel(null);
    }

    /** Requests cancellation of this run with {@code reason}; see {@link VardeFlows#cancel(UUID, String)}. */
    boolean cancel(@Nullable String reason);

    /**
     * Waits up to {@code timeout} for the run to finish and returns its output. Woken by a {@code NOTIFY} from the
     * node that finished the run (the first await on a node opens one {@code LISTEN} connection), and re-reads the run
     * at least every second.
     *
     * @throws FlowFailedException if the run failed, was cancelled or was terminated
     * @throws TimeoutException    if the run did not finish in time
     */
    @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException;

    /** Waits up to {@code timeout} for the run to finish and returns how it ended. */
    RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException;
}
