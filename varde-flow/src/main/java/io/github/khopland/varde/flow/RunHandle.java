package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

import org.jspecify.annotations.Nullable;

/**
 * A started workflow run, returned by {@link VardeFlows#start} and {@link VardeFlows#run}.
 *
 * @param <O> workflow output type
 */
public interface RunHandle<O> {

    UUID id();

    WorkflowRef<?, O> workflow();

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

    /** The value last published under {@code key} with {@link Flow#publish(StateKey, Object)}, or empty. */
    <V> Optional<V> query(StateKey<V> key);

    /** Sends {@code signal} to this run; see {@link VardeFlows#signal(UUID, SignalRef, Object, String)}. */
    <S> SignalDelivery signal(SignalRef<S> signal, @Nullable S payload);

    /** Sends {@code signal} once per {@code dedupKey}; see {@link VardeFlows#signal(UUID, SignalRef, Object, String)}. */
    <S> SignalDelivery signal(SignalRef<S> signal, @Nullable S payload, String dedupKey);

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
