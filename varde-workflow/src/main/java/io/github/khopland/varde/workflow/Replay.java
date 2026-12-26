package io.github.khopland.varde.workflow;

import io.github.khopland.varde.workflow.Journal.Entry;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** What a replay needs from outside: only values. It never saves, starts or asks about other runs. */
final class Replay implements Backend {

    private final Values values;

    private Replay(Values values) {
        this.values = values;
    }

    /** Goes through a snapshot's journal with the code of a workflow. */
    static <I, O> ReplayResult of(WorkflowDefinition<I, O> definition, Values values, RunSnapshot snapshot) {
        Checks.that(definition.name().equals(snapshot.workflowName()), "The snapshot is of workflow '"
            + snapshot.workflowName() + "', not '" + definition.name() + "'");
        return new Activation<>(definition, snapshot.row(), new Replay(values), new Batch<>(1, 1), Runnable::run).replay();
    }

    /** Returns the names of signals currently awaited by a waiting run. */
    static <I, O> java.util.Set<String> awaitedSignals(WorkflowDefinition<I, O> definition, Values values, RunSnapshot snapshot) {
        Checks.that(definition.name().equals(snapshot.workflowName()), "The snapshot is of workflow '"
            + snapshot.workflowName() + "', not '" + definition.name() + "'");
        return new Activation<>(definition, snapshot.row(), new Replay(values), new Batch<>(1, 1), Runnable::run).awaitedSignals();
    }

    @Override
    public Instant now() {
        return Instant.now();
    }

    @Override
    public Values values() {
        return values;
    }

    @Override
    public WorkflowObserver observer() {
        return WorkflowObserver.NOOP;
    }

    @Override
    public WorkflowOptions options(String workflow) {
        return WorkflowOptions.defaults();
    }

    @Override
    public void save(Save save) {
        throw new UnsupportedOperationException("A replay saves nothing");
    }

    @Override
    public <R extends @Nullable Object> R transact(SqlCode<R> code) {
        throw new UnsupportedOperationException("A replay executes no steps");
    }

    @Override
    public @Nullable UUID holder(String workflow, String key) {
        return null;
    }

    @Override
    public @Nullable Entry result(UUID run) {
        return null;
    }

    @Override
    public List<Message> cancelChildren(RunRow run) {
        return List.of();
    }
}
