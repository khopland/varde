package io.github.khopland.varde.flow;

import java.time.Instant;
import java.time.InstantSource;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;

/** What {@link VardeFlows} binds to when its engine starts. */
record FlowRuntime(
    CheckpointStore store,
    CheckpointValues values,
    PayloadCodecs engineCodecs,
    CheckpointCodecs checkpointCodecs,
    InstantSource clock
) {

    Instant now() {
        return clock.instant();
    }

    PayloadCodecs codecsFor(Task<?> task) {
        return checkpointCodecs.codecsFor(task, engineCodecs);
    }
}
