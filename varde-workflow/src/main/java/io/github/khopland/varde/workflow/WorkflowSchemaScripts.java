package io.github.khopland.varde.workflow;

import java.util.List;

import io.github.khopland.varde.engine.SchemaScripts;

/** The workflow tables, which {@code SchemaMigrator} creates with the core's. */
public final class WorkflowSchemaScripts implements SchemaScripts {

    @Override
    public List<String> scriptNames() {
        return List.of("V004__varde_workflow.sql", "V010__varde_workflow_consolidation.sql");
    }
}
