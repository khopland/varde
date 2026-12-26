package io.github.khopland.varde.resilience;

import java.util.List;

import io.github.khopland.varde.engine.SchemaScripts;

/** The {@code varde-resilience} tables, applied by {@code SchemaMigrator} when this module is on the class path. */
public final class ResilienceSchemaScripts implements SchemaScripts {

    @Override
    public String module() {
        return "varde-resilience";
    }

    @Override
    public List<String> scriptNames() {
        return List.of("V005__varde_resilience.sql", "V009__varde_resilience_autopilot.sql");
    }
}
