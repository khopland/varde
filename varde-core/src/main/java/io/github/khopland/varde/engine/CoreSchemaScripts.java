package io.github.khopland.varde.engine;

import java.util.List;

/** The core's tables. */
public final class CoreSchemaScripts implements SchemaScripts {

    @Override
    public String module() {
        return "varde-core";
    }

    @Override
    public List<String> scriptNames() {
        return List.of("V001__varde_schema.sql", "V006__varde_batch_cancelled_idx.sql");
    }
}
