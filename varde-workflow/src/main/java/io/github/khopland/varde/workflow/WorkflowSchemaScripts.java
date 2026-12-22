package io.github.khopland.varde.workflow;

import io.github.khopland.varde.engine.SchemaScripts;
import java.util.List;

/** The workflow table, which {@code SchemaMigrator} creates with the core's. */
public final class WorkflowSchemaScripts implements SchemaScripts {

    @Override
    public List<String> scriptNames() {
        return List.of("V004__varde_workflow.sql");
    }
}
