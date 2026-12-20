package io.github.khopland.varde.engine;

import java.util.List;

/** The core's tables. */
public final class CoreSchemaScripts implements SchemaScripts {

    @Override
    public List<String> scriptNames() {
        return List.of("V001__varde_schema.sql", "V005__varde_dedup_window.sql", "V006__varde_task_batch.sql",
            "V007__varde_fair_ordering.sql", "V008__varde_core_consolidation.sql", "V012__varde_index_tuning.sql");
    }
}
