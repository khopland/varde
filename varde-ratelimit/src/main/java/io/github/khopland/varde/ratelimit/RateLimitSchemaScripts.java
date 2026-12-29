package io.github.khopland.varde.ratelimit;

import java.util.List;

import io.github.khopland.varde.engine.SchemaScripts;

/** The {@code varde-ratelimit} tables, applied by {@code SchemaMigrator} when this module is on the class path. */
public final class RateLimitSchemaScripts implements SchemaScripts {

    @Override
    public String module() {
        return "varde-ratelimit";
    }

    @Override
    public List<String> scriptNames() {
        return List.of("V005__varde_ratelimit.sql");
    }

    @Override
    public List<String> purgeableTables() {
        return List.of("rate_limit_bucket", "rate_limit_override");
    }
}
