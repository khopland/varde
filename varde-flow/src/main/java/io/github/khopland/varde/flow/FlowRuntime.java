package io.github.khopland.varde.flow;

import java.time.Instant;
import java.time.InstantSource;
import java.util.function.Function;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/** What {@link VardeFlows} binds to when its engine starts. {@code varde} is null when no workflow is registered. */
record FlowRuntime(
    CheckpointStore store,
    FlowStore flowStore,
    CheckpointValues values,
    PayloadCodecs engineCodecs,
    CheckpointCodecs checkpointCodecs,
    InstantSource clock,
    TransactionBinding transactionBinding,
    @Nullable Varde varde,
    RunWatcher watcher,
    Function<String, @Nullable WorkflowDefinition<?, ?>> definitionLookup
) {

    Instant now() {
        return clock.instant();
    }

    PayloadCodecs codecsFor(Task<?> task) {
        return checkpointCodecs.codecsFor(task, engineCodecs);
    }

    @Nullable WorkflowDefinition<?, ?> definition(String name) {
        return definitionLookup.apply(name);
    }
}
