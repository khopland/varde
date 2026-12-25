package io.github.khopland.varde;

import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.SchemaScripts;
import io.github.khopland.varde.engine.SqlSchema;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Applies Varde's versioned DDL schema scripts (each at most once, tracked in {@code varde.schema_version}): the
 * core's, and those of the other Varde modules on the class path, such as {@code varde-recurring}, {@code varde-feed},
 * {@code varde-workflow} and {@code varde-resilience}.
 *
 * <p>Every module keeps its scripts in {@code io/github/khopland/varde/db/}, numbered across all modules, so one
 * Flyway location ({@link #FLYWAY_LOCATION}) and one Liquibase changelog ({@link #LIQUIBASE_CHANGELOG}) apply the same
 * files to the same schema.
 */
public final class SchemaMigrator {

    /**
     * Classpath location to pass to Flyway's {@code locations(...)} when managing Varde's schema externally. It holds
     * the scripts of every Varde module on the class path.
     */
    public static final String FLYWAY_LOCATION = "classpath:io/github/khopland/varde/db";

    /** The directory, in every module's jar, of its scripts. */
    private static final String SCRIPT_DIR = "/io/github/khopland/varde/db/";

    /**
     * Classpath master changelog to include from Liquibase when managing Varde's schema externally. It includes the
     * changelogs of every Varde module on the class path.
     */
    public static final String LIQUIBASE_CHANGELOG = "classpath:io/github/khopland/varde/db/liquibase/varde-changelog.xml";

    private static final Pattern SCRIPT_NAME = Pattern.compile("V(\\d+)__[a-z0-9_]+\\.sql");

    private SchemaMigrator() {}

    /**
     * File names of the scripts in {@code io/github/khopland/varde/db/}, the core's and those of the modules on the
     * class path, in version order.
     */
    public static List<String> scriptNames() {
        return scripts().stream().map(Versioned::resource).toList();
    }

    /** Applies the scripts to the schema {@code varde} (created if missing). */
    public static void migrate(DataSource dataSource) {
        migrate(dataSource, SqlSchema.DEFAULT_NAME);
    }

    /** Applies the scripts to {@code schema} (created if missing). */
    public static void migrate(DataSource dataSource, String schema) {
        try (Connection conn = SqlSchema.of(schema).wrap(dataSource).getConnection()) {
            boolean previousAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean completed = false;
            try (Statement stmt = conn.createStatement()) {
                // Serialize concurrent node startups migrating the same DB
                stmt.execute("SELECT pg_advisory_xact_lock(1003, 0)");
                Set<Integer> applied = appliedVersions(stmt);
                refuseOldSchema(stmt);
                for (Versioned v : scripts()) {
                    if (!applied.contains(v.version())) {
                        stmt.execute(v.load());
                    }
                }
                conn.commit();
                completed = true;
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            } finally {
                if (completed || !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(previousAutoCommit);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate Varde schema", e);
        }
    }

    /**
     * Checks that this version of Varde can work with the tables in {@code schema}: every script of the modules on the class
     * path has run, and no newer version has changed the tables in a way that this one can't deal with. Varde does this
     * whenever it starts.
     *
     * @throws VardeSetupException if it can't, with what to do about it
     */
    public static void check(DataSource dataSource, String schema) {
        Map<String, Integer> needs = new HashMap<>();
        Set<Integer> applied;
        try (Connection conn = SqlSchema.of(schema).wrap(dataSource).getConnection(); Statement stmt = conn.createStatement()) {
            refuseOldSchema(stmt);
            applied = appliedVersions(stmt);
            if (!applied.isEmpty()) {
                try (ResultSet rs = stmt.executeQuery("SELECT module, max(needs) FROM varde.schema_version GROUP BY module")) {
                    while (rs.next()) {
                        needs.put(rs.getString(1), rs.getInt(2));
                    }
                }
            }
            if (!conn.getAutoCommit()) {
                conn.rollback();
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to read which version Varde's schema has", e);
        }
        List<Versioned> scripts = scripts();
        List<String> missing = scripts.stream().filter(script -> !applied.contains(script.version())).map(Versioned::resource).toList();
        if (!missing.isEmpty()) {
            throw new VardeSetupException("The schema \"" + schema + "\" lacks " + String.join(", ", missing) + ".",
                "Run Varde's migration before the application starts, or let Varde do it with migrateSchema(true), or with Spring "
                + "with varde.migrate-schema=true.");
        }
        needs.forEach((module, needed) -> {
            OptionalInt newest = scripts.stream().filter(script -> script.module().equals(module)).mapToInt(Versioned::version).max();
            if (newest.isPresent() && newest.getAsInt() < needed) {
                throw new VardeSetupException("A newer version of " + module + " has changed the tables in the schema \"" + schema
                    + "\" (script " + needed + "), and this version, which knows them up to script " + newest.getAsInt()
                    + ", can't work with them.", "Upgrade this application.");
            }
        });
    }

    /**
     * Every versioned script rendered for {@code schema}, in order, for applying the DDL with your own
     * tooling. Flyway can also apply the bundled scripts as they are, for the default schema only.
     */
    public static List<String> script(String schema) {
        SqlSchema target = SqlSchema.of(schema);
        List<String> out = new ArrayList<>();
        for (Versioned v : scripts()) {
            out.add(target.render(v.load()));
        }
        return List.copyOf(out);
    }

    /** The schema before version 0.3 cannot be migrated. */
    private static void refuseOldSchema(Statement stmt) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("SELECT to_regclass('varde.dead_letter') IS NOT NULL")) {
            rs.next();
            if (rs.getBoolean(1)) {
                throw new VardeSetupException("This database has the schema of Varde 0.2 or older, which this version can't read.",
                    "Finish its tasks with the old version and then drop the schema, or configure another schema name.");
            }
        }
    }

    private static Set<Integer> appliedVersions(Statement stmt) throws SQLException {
        Set<Integer> applied = new HashSet<>();
        try (ResultSet rs = stmt.executeQuery("SELECT to_regclass('varde.schema_version') IS NOT NULL")) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return applied;
            }
        }
        try (ResultSet rs = stmt.executeQuery("SELECT version FROM varde.schema_version")) {
            while (rs.next()) {
                applied.add(rs.getInt(1));
            }
        }
        return applied;
    }

    /** The scripts of every {@link SchemaScripts} on the class path, the core's included, in version order. */
    private static List<Versioned> scripts() {
        Map<Integer, Versioned> byVersion = new TreeMap<>();
        for (SchemaScripts module : ServiceLoader.load(SchemaScripts.class, SchemaMigrator.class.getClassLoader())) {
            for (String name : module.scriptNames()) {
                Versioned script = new Versioned(version(name), name, module.module(), module.getClass());
                Versioned clash = byVersion.putIfAbsent(script.version(), script);
                if (clash != null && !clash.resource().equals(name)) {
                    throw new VardeException("Schema scripts " + clash.resource() + " and " + name
                        + " have the same version");
                }
            }
        }
        return List.copyOf(byVersion.values());
    }

    private static int version(String name) {
        Matcher m = SCRIPT_NAME.matcher(name);
        if (!m.matches()) {
            throw new VardeException("Schema script name must look like V001__name.sql: " + name);
        }
        return Integer.parseInt(m.group(1));
    }

    /** One script: its version, its file name, its module, and the class whose jar holds it. */
    private record Versioned(int version, String resource, String module, Class<?> owner) {

        String load() {
            return ExtensionJdbc.loadSqlResource(owner, SCRIPT_DIR + resource);
        }
    }
}
