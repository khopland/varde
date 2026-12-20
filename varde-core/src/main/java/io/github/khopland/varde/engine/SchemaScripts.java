package io.github.khopland.varde.engine;

import java.util.List;

/**
 * The schema scripts one Varde module adds to Varde's schema. {@link SchemaMigrator} finds every implementation on the
 * class path with {@link java.util.ServiceLoader} (registered in
 * {@code META-INF/services/io.github.khopland.varde.engine.SchemaScripts}) and applies the scripts of all of them, each
 * once, in version order.
 *
 * <p>For Varde's own modules only: versions are numbered across all of them, so a new script takes the next version no
 * module uses yet. Each script lives in {@code io/github/khopland/varde/db/} of its module's jar, has a Liquibase
 * changelog of the same name in {@code db/liquibase/changes/}, and records its version in {@code varde.schema_version}
 * itself.
 */
public interface SchemaScripts {

    /** File names of this module's scripts, such as {@code V003__varde_feed.sql}, in version order. */
    List<String> scriptNames();
}
