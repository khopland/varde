package io.github.khopland.varde.workflow;

import io.github.khopland.varde.engine.SchemaScripts;
import java.util.List;

/** The workflow table, which {@code SchemaMigrator} creates with the core's. */
public final class WorkflowSchemaScripts implements SchemaScripts {

    @Override
    public String module() {
        return "varde-workflow";
    }

    @Override
    public List<String> scriptNames() {
        return List.of("V004__varde_workflow.sql", "V007__varde_workflow_headers.sql");
    }
}
