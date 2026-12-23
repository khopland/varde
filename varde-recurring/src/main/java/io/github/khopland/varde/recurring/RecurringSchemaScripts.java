package io.github.khopland.varde.recurring;

import java.util.List;

import io.github.khopland.varde.engine.SchemaScripts;

/** The schedule table, which {@code SchemaMigrator} creates with the core's. */
public final class RecurringSchemaScripts implements SchemaScripts {

    @Override
    public String module() {
        return "varde-recurring";
    }

    @Override
    public List<String> scriptNames() {
        return List.of("V002__varde_recurring.sql");
    }
}
