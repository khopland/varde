package io.github.khopland.varde.workflow;

import java.time.Instant;
import java.time.InstantSource;
import java.util.Objects;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.SqlSchema;

/** Live runtime dependencies of {@link VardeWorkflows}, bound when {@link Varde#start()} runs. */
final class WorkflowRuntime {

    private final Varde varde;
    private final DataSource dataSource;
    private final SqlSchema schema;
    private final PayloadCodecs engineCodecs;
    private final CheckpointValues values;
    private final InstantSource clock;
    private final TransactionBinding transactionBinding;
    private final WorkflowStore store;
    private final RunWatcher watcher;
    private final WorkflowObserver observer;
    private final VardeWorkflows workflows;

    WorkflowRuntime(
        Varde varde,
        DataSource dataSource,
        SqlSchema schema,
        PayloadCodecs engineCodecs,
        CheckpointValues values,
        InstantSource clock,
        TransactionBinding transactionBinding,
        WorkflowObserver observer,
        VardeWorkflows workflows
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.engineCodecs = Objects.requireNonNull(engineCodecs, "engineCodecs");
        this.values = Objects.requireNonNull(values, "values");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.transactionBinding = Objects.requireNonNull(transactionBinding, "transactionBinding");
        this.observer = Objects.requireNonNull(observer, "observer");
        this.workflows = Objects.requireNonNull(workflows, "workflows");
        this.store = new WorkflowStore(dataSource, schema);
        this.watcher = new RunWatcher(dataSource, store.doneChannel());
    }

    Varde varde() {
        return varde;
    }

    DataSource dataSource() {
        return dataSource;
    }

    SqlSchema schema() {
        return schema;
    }

    PayloadCodecs engineCodecs() {
        return engineCodecs;
    }

    CheckpointValues values() {
        return values;
    }

    InstantSource clock() {
        return clock;
    }

    TransactionBinding transactionBinding() {
        return transactionBinding;
    }

    Instant now() {
        return clock.instant();
    }

    WorkflowStore store() {
        return store;
    }

    RunWatcher watcher() {
        return watcher;
    }

    WorkflowObserver observer() {
        return observer;
    }

    VardeWorkflows workflows() {
        return workflows;
    }

    void close() {
        watcher.close();
    }
}
