package io.github.khopland.varde.flow;

import java.time.Instant;
import java.time.InstantSource;
import java.util.function.Function;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/** What {@link VardeFlows} binds to when its engine starts. {@code varde} is null when no workflow is registered. */
record FlowRuntime(
    FlowStore flowStore,
    CheckpointValues values,
    PayloadCodecs engineCodecs,
    InstantSource clock,
    TransactionBinding transactionBinding,
    @Nullable Varde varde,
    RunWatcher watcher,
    Function<String, @Nullable WorkflowDefinition<?, ?>> definitionLookup,
    FlowObserver observer
) {

    Instant now() {
        return clock.instant();
    }

    @Nullable WorkflowDefinition<?, ?> definition(String name) {
        return definitionLookup.apply(name);
    }
}
