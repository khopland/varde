package io.github.khopland.varde.engine;

import java.util.List;

/** The core's tables. */
public final class CoreSchemaScripts implements SchemaScripts {

    @Override
    public List<String> scriptNames() {
        return List.of("V001__varde_schema.sql", "V005__varde_dedup_window.sql", "V006__varde_task_batch.sql");
    }
}
