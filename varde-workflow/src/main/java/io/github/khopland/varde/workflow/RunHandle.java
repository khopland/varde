package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * A started workflow run, returned by {@link VardeWorkflows#start} and {@link VardeWorkflows#run}.
 *
 * @param <O> workflow output type
 */
public interface RunHandle<O> {

    UUID id();

    String workflowName();

    TypeRef<O> outputType();

    String businessKey();

    boolean created();

    RunStatus status();

    Optional<RunOutcome<O>> outcome();

    <V> Optional<V> query(Class<V> stateType);

    SignalDelivery signal(Object payload);

    <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload);

    <S> SignalDelivery signal(Class<S> signalType, @Nullable S payload, @Nullable String dedupKey);

    default boolean cancel() {
        return cancel(null);
    }

    boolean cancel(@Nullable String reason);

    @Nullable O await(Duration timeout) throws TimeoutException, InterruptedException;

    RunOutcome<O> awaitOutcome(Duration timeout) throws TimeoutException, InterruptedException;
}
