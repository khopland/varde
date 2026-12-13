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

    /**
     * Waits up to {@code timeout} for the run to finish and returns its output.
     *
     * @throws FlowFailedException if the run failed, was cancelled or was terminated
     * @throws TimeoutException    if the run did not finish in time
     */
    @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException;

    /** Waits up to {@code timeout} for the run to finish and returns how it ended. */
    RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException;
}
