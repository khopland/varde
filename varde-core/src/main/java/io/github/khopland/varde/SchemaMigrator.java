package io.github.khopland.varde;

import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.SchemaScripts;
import io.github.khopland.varde.engine.SqlSchema;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies Varde's versioned DDL schema scripts (each at most once, tracked in {@code varde.schema_version}): the
 * core's, and those of the other Varde modules on the class path, such as {@code varde-recurring}
 * and {@code varde-ratelimit}.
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
     * changelogs of every Varde module on the class path. Set the Liquibase property {@code varde.schema} (default
     * {@code varde}) before including it to install into a custom schema.
     */
    public static final String LIQUIBASE_CHANGELOG = "classpath:io/github/khopland/varde/db/liquibase/varde-changelog.xml";

    private static final Pattern SCRIPT_NAME = Pattern.compile("V(\\d+)__([a-z0-9_]+)\\.sql");
    private static final int MIN_POSTGRES_MAJOR = 15;
    private static final Duration LOCK_PAUSE = Duration.ofSeconds(1);
    private static final Duration LOCK_PATIENCE = Duration.ofSeconds(90);

    private static final Logger log = LoggerFactory.getLogger(SchemaMigrator.class);

    /**
     * One versioned DDL script rendered for a target PostgreSQL schema, for use with external migration tools such as
     * Flyway's {@code JavaMigration} when targeting a custom schema.
     *
     * @param version numeric migration version (for example {@code 1} for {@code V001__varde_schema.sql})
     * @param module the Varde module that owns the script (for example {@code "varde-core"})
     * @param description human-readable description derived from the script file name (for example {@code "varde schema"})
     * @param sql DDL rendered for the target schema
     */
    public record SchemaScript(int version, String module, String description, String sql) {
        public SchemaScript {
            Objects.requireNonNull(module, "module");
            Objects.requireNonNull(description, "description");
            Objects.requireNonNull(sql, "sql");
        }
    }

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

    /**
     * Applies the scripts to {@code schema} (created if missing).
     *
     * <p>A script that has to wait for a table, because some other transaction uses it, holds up everyone who comes after it.
     * So it gives up after twice the server's {@code deadlock_timeout}, which is two seconds unless you change it, and tries again
     * a little later. This fails if that has not helped for a minute and a half. Other nodes that start meanwhile wait for their
     * turn, and try only once if they have waited that long too.
     */
    public static void migrate(DataSource dataSource, String schema) {
        migrate(dataSource, schema, LOCK_PATIENCE, () -> LockSupport.parkNanos(LOCK_PAUSE.toNanos()));
    }

    static void migrate(DataSource dataSource, String schema, Duration patience, Runnable pause) {
        long start = System.nanoTime();
        try (Connection conn = SqlSchema.of(schema).wrap(dataSource).getConnection()) {
            boolean previousAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean completed = false;
            try (Statement stmt = conn.createStatement()) {
                checkPostgresVersion(stmt);
                // Serialize concurrent node startups migrating the same DB, for as long as it takes
                stmt.execute("SET LOCAL lock_timeout = 0");
                stmt.execute("SELECT pg_advisory_xact_lock(1003, 0)");
                Set<Integer> applied = appliedVersions(stmt);
                refuseOldSchema(stmt, schema);
                List<Versioned> missing = scripts().stream().filter(script -> !applied.contains(script.version())).toList();
                // Longer than deadlock_timeout, after which Postgres cancels an autovacuum that is in the way
                stmt.execute("""
                    SELECT set_config('lock_timeout', (2 * setting::bigint)::text, true)
                    FROM pg_settings WHERE name = 'deadlock_timeout'""");
                while (!applied(conn, stmt, missing, schema, start, patience, pause)) {
                    // Again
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
            if ("42501".equals(e.getSQLState())) {
                throw insufficientPrivileges(schema, e);
            }
            throw new VardeException("Failed to migrate Varde schema", e);
        }
    }

    /**
     * Runs the scripts, or none of them if a table is in use. Then it lets go of the tables, but not of the lock that keeps other
     * nodes out: they would try right after it, and one of them would always be in the way of pushes and claims.
     */
    private static boolean applied(Connection conn, Statement stmt, List<Versioned> scripts, String schema, long start, Duration patience, Runnable pause)
            throws SQLException {
        Savepoint before = conn.setSavepoint();
        try {
            for (Versioned script : scripts) {
                stmt.execute(script.load());
            }
            return true;
        } catch (SQLException e) {
            // 55P03 is the lock timeout. A deadlock (40P01) is with a transaction that has a table and waits for another
            if (!"55P03".equals(e.getSQLState()) && !"40P01".equals(e.getSQLState())) {
                throw e;
            }
            conn.rollback(before);
            log.warn("Varde's schema \"{}\" waits to be migrated, as another transaction uses its tables", schema);
            pause.run(); // before giving up too, or the nodes that waited longest would each be in the way in turn, with no break
            if (System.nanoTime() - start >= patience.toNanos() || Thread.currentThread().isInterrupted()) {
                throw new VardeException("Failed to migrate Varde schema \"" + schema + "\": another transaction kept using its tables. "
                    + "Look for a long one in pg_stat_activity (xact_start), and start again", e);
            }
            return false;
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
            checkPostgresVersion(stmt);
            refuseOldSchema(stmt, schema);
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
            if ("42501".equals(e.getSQLState())) {
                throw insufficientPrivileges(schema, e);
            }
            throw new VardeException("Failed to read which version Varde's schema has", e);
        }
        List<Versioned> scripts = scripts();
        List<String> missing = scripts.stream().filter(script -> !applied.contains(script.version())).map(Versioned::resource).toList();
        if (!missing.isEmpty()) {
            throw new VardeSetupException(Diagnostic.error("VRD-E103", "schema \"" + schema + "\" is missing Varde migration scripts")
                .location(Diagnostic.Location.Kind.DATABASE, "schema \"" + schema + "\"")
                .comparison("missing scripts", "expected", String.join(", ", missing), "applied", applied.isEmpty() ? "(none)" : applied.size() + " script(s)")
                .note("Varde verifies that every schema script for modules on the classpath has been applied before starting.")
                .fix("Let Varde apply migrations automatically on startup",
                    "Java:   Varde.builder(dataSource).migrateSchema(true)...\nSpring: varde.migrate-schema=true", "properties")
                .fix("Or apply Varde's bundled scripts via Flyway / Liquibase before startup",
                    "Flyway:    locations(\"" + FLYWAY_LOCATION + "\")\nLiquibase: include \"" + LIQUIBASE_CHANGELOG + "\"", "java")
                .doc("docs/configuration.md#schema-migration")
                .build());
        }
        needs.forEach((module, needed) -> {
            OptionalInt newest = scripts.stream().filter(script -> script.module().equals(module)).mapToInt(Versioned::version).max();
            if (newest.isPresent() && newest.getAsInt() < needed) {
                throw new VardeSetupException(Diagnostic.error("VRD-E104", "database schema is newer than this version of " + module)
                    .location(Diagnostic.Location.Kind.DATABASE, "schema \"" + schema + "\"")
                    .comparison(module + " schema", "this node supports", "up to script " + newest.getAsInt(), "database requires", "script " + needed)
                    .note("A newer version of " + module + " changed the tables in a way this version cannot read safely.")
                    .fix("Upgrade this application's Varde dependency to match or exceed the version that migrated the database")
                    .doc("docs/configuration.md#schema-migration")
                    .build());
            }
        });
    }

    /**
     * Every versioned script rendered for {@code schema}, in order, for applying the DDL with your own
     * tooling. See {@link #scripts(String)} for metadata alongside the SQL (for example, to wrap in Flyway's
     * {@code JavaMigration}).
     */
    public static List<String> script(String schema) {
        return scripts(schema).stream().map(SchemaScript::sql).toList();
    }

    /**
     * Every versioned script rendered for {@code schema}, in version order, with its version, owning module, and
     * description. Useful when integrating with external migration tools such as Flyway's {@code JavaMigration}
     * against a non-default schema.
     */
    public static List<SchemaScript> scripts(String schema) {
        SqlSchema target = SqlSchema.of(schema);
        List<SchemaScript> out = new ArrayList<>();
        for (Versioned v : scripts()) {
            out.add(new SchemaScript(v.version(), v.module(), v.description(), target.render(v.load())));
        }
        return List.copyOf(out);
    }

    private static void checkPostgresVersion(Statement stmt) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("SELECT current_setting('server_version_num')::int, current_setting('server_version')")) {
            if (!rs.next()) {
                return;
            }
            int versionNum = rs.getInt(1);
            String serverVersion = rs.getString(2);
            int major = versionNum / 10_000;
            if (major < MIN_POSTGRES_MAJOR) {
                throw new VardeSetupException(Diagnostic.error("VRD-E102", "Postgres " + serverVersion + " is not supported")
                    .location(Diagnostic.Location.Kind.DATABASE, "PostgreSQL server")
                    .comparison("PostgreSQL major", "required", ">= " + MIN_POSTGRES_MAJOR, "connected", serverVersion)
                    .note("Varde relies on PostgreSQL " + MIN_POSTGRES_MAJOR + "+ features and query planner behavior.")
                    .fix("Upgrade the PostgreSQL server to version " + MIN_POSTGRES_MAJOR + " or newer")
                    .doc("docs/architecture.md")
                    .build());
            }
        }
    }

    private static VardeSetupException insufficientPrivileges(String schema, SQLException cause) {
        return new VardeSetupException(Diagnostic.error("VRD-E106", "database user lacks privileges to access or migrate schema \"" + schema + "\"")
            .location(Diagnostic.Location.Kind.DATABASE, "schema \"" + schema + "\"", "SQLSTATE 42501")
            .summary(cause.getMessage())
            .note("Automatic schema migration requires CREATE privileges on the database or target schema.")
            .fix("Grant schema privileges to the application's database role",
                "GRANT CREATE ON DATABASE <db> TO <role>;\nGRANT ALL ON SCHEMA " + schema + " TO <role>;", "sql")
            .fix("Or run migrations with a privileged role via Flyway/Liquibase and disable auto-migration",
                "varde.migrate-schema=false", "properties")
            .doc("docs/configuration.md#schema-migration")
            .build(), cause);
    }

    /**
     * The schema before version 0.4 cannot be migrated. Before 0.3 it had a table for dead letters, and 0.3 had the first script of
     * today without the column for the concurrency.
     */
    private static void refuseOldSchema(Statement stmt, String schema) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("""
            SELECT to_regclass('varde.dead_letter') IS NOT NULL OR (to_regclass('varde.topic') IS NOT NULL AND NOT EXISTS (
                SELECT FROM pg_attribute WHERE attrelid = to_regclass('varde.topic') AND attname = 'concurrency'))""")) {
            rs.next();
            if (rs.getBoolean(1)) {
                throw new VardeSetupException(Diagnostic.error("VRD-E105", "schema \"" + schema + "\" belongs to Varde 0.3 or older")
                    .location(Diagnostic.Location.Kind.DATABASE, "schema \"" + schema + "\"")
                    .note("The schema of Varde 0.3 or older cannot be migrated to this version.")
                    .fix("Let the old version finish its tasks, then drop the schema or configure a new schema name",
                        "varde.schema=varde_v2", "properties")
                    .doc("docs/configuration.md#upgrading")
                    .build());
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
                Matcher m = matchScriptName(name);
                Versioned script = new Versioned(
                    Integer.parseInt(m.group(1)),
                    name,
                    module.module(),
                    m.group(2).replace('_', ' '),
                    module.getClass());
                Versioned clash = byVersion.putIfAbsent(script.version(), script);
                if (clash != null && !clash.resource().equals(name)) {
                    throw new VardeException("Schema scripts " + clash.resource() + " and " + name
                        + " have the same version");
                }
            }
        }
        return List.copyOf(byVersion.values());
    }

    private static Matcher matchScriptName(String name) {
        Matcher m = SCRIPT_NAME.matcher(name);
        if (!m.matches()) {
            throw new VardeException("Schema script name must look like V001__name.sql: " + name);
        }
        return m;
    }

    /** One script: its version, its file name, its module, its description, and the class whose jar holds it. */
    private record Versioned(int version, String resource, String module, String description, Class<?> owner) {

        String load() {
            return ExtensionJdbc.loadSqlResource(owner, SCRIPT_DIR + resource);
        }
    }
}
