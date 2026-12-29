package io.github.khopland.varde.engine;

import io.github.khopland.varde.SchemaMigrator;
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
 * itself. It is never changed after a release. docs/development.md has the rules for what it may do.
 */
public interface SchemaScripts {

    /** The module's name, such as {@code varde-recurring}, which its scripts record too. */
    String module();

    /** File names of this module's scripts, such as {@code V002__varde_recurring.sql}, in version order. */
    List<String> scriptNames();

    /**
     * Unqualified table names in the {@code varde} schema whose rows {@link EngineTestHooks#purgeTaskStateForTests()}
     * deletes between tests. Each name must be a plain SQL identifier ({@code [a-z_][a-z0-9_]*}).
     */
    default List<String> purgeableTables() {
        return List.of();
    }
}
