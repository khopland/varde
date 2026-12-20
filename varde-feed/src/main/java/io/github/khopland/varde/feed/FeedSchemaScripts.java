package io.github.khopland.varde.feed;

import java.util.List;

import io.github.khopland.varde.engine.SchemaScripts;

/** The feed tables, which {@code SchemaMigrator} creates with the core's. */
public final class FeedSchemaScripts implements SchemaScripts {

    @Override
    public List<String> scriptNames() {
        return List.of("V003__varde_feed.sql", "V011__varde_feed_consolidation.sql");
    }
}
