package io.github.khopland.varde.spring;

import io.github.khopland.varde.SchemaMigrator;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;
import javax.xml.parsers.DocumentBuilderFactory;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import liquibase.Scope;
import liquibase.changelog.ChangeLogParameters;
import liquibase.command.CommandScope;
import liquibase.command.core.UpdateCommandStep;
import liquibase.command.core.helpers.DatabaseChangelogCommandStep;
import liquibase.command.core.helpers.DbUrlConnectionArgumentsCommandStep;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.flywaydb.core.api.migration.Context;
import org.flywaydb.core.api.migration.JavaMigration;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * With every Varde module on the class path, the built-in migrator, one Flyway location and one Liquibase changelog
 * create the same tables, and record the same versions. The modules have no schema tests of their own.
 */
class VardeSchemaMigrationTest {

    @Test
    void schemaMigratorAppliesEveryModuleInVersionOrder() throws Exception {
        assertThat(SchemaMigrator.scriptNames()).containsExactly(
            "V001__varde_schema.sql",
            "V002__varde_recurring.sql",
            "V005__varde_ratelimit.sql",
            "V006__varde_batch_cancelled_idx.sql");
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase()) {
            SchemaMigrator.migrate(db.dataSource());
            SchemaMigrator.migrate(db.dataSource()); // nothing left to apply
            assertThat(rows(db.dataSource(), "SELECT version FROM varde.schema_version ORDER BY version"))
                .containsExactly("1", "2", "5", "6");
            assertThat(rows(db.dataSource(), """
                SELECT table_name FROM information_schema.tables
                 WHERE table_schema = 'varde' AND table_type = 'BASE TABLE'
                 ORDER BY table_name""")).containsExactly(
                "admin_action", "node",
                "rate_limit_bucket", "rate_limit_override", "run_queue", "schedule", "schema_version", "task_batch", "task_outcome", "topic");
        }
    }

    @Test
    void everyScriptHasALiquibaseChangelogOfTheSameName() throws Exception {
        for (String script : SchemaMigrator.scriptNames()) {
            String changelog = "/io/github/khopland/varde/db/liquibase/changes/" + script.replace(".sql", ".xml");
            try (InputStream in = SchemaMigrator.class.getResourceAsStream(changelog)) {
                assertThat(in).as("Liquibase changelog at %s", changelog).isNotNull();
                var doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(in);
                NodeList changeSets = doc.getElementsByTagName("changeSet");
                assertThat(changeSets.getLength()).isEqualTo(1);
                String versionPrefix = "varde-" + script.substring(1, script.indexOf("__")) + "-";
                assertThat(((Element) changeSets.item(0)).getAttribute("id")).startsWith(versionPrefix);
                NodeList sqlFiles = doc.getElementsByTagName("sqlFile");
                assertThat(sqlFiles.getLength()).isEqualTo(1);
                Element sqlFile = (Element) sqlFiles.item(0);
                assertThat(sqlFile.getAttribute("path")).isEqualTo("../../" + script);
                assertThat(sqlFile.getAttribute("relativeToChangelogFile")).isEqualTo("true");
                assertThat(sqlFile.getAttribute("splitStatements")).isEqualTo("false");
                NodeList modifySqls = doc.getElementsByTagName("modifySql");
                assertThat(modifySqls.getLength()).isEqualTo(1);
                assertThat(((Element) modifySqls.item(0)).getAttribute("dbms")).isEqualTo("postgresql");
                NodeList replaces = ((Element) modifySqls.item(0)).getElementsByTagName("replace");
                assertThat(replaces.getLength()).isGreaterThanOrEqualTo(1);
                assertThat(((Element) replaces.item(0)).getAttribute("replace")).isEqualTo("varde.");
                assertThat(((Element) replaces.item(0)).getAttribute("with")).isEqualTo("${varde.schema}.");
            }
        }
    }

    /** A changed script fails Flyway's validation, and the built-in migrator does not run it again. */
    @Test
    void aReleasedScriptNeverChanges() throws Exception {
        List<String> now = new ArrayList<>();
        for (String script : SchemaMigrator.scriptNames()) {
            try (InputStream in = SchemaMigrator.class.getResourceAsStream("/io/github/khopland/varde/db/" + script)) {
                byte[] hash = MessageDigest.getInstance("SHA-256").digest(Objects.requireNonNull(in).readAllBytes());
                now.add(HexFormat.of().formatHex(hash) + "  " + script);
            }
        }
        try (InputStream in = Objects.requireNonNull(getClass().getResourceAsStream("/released-scripts.txt"))) {
            List<String> released = new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().filter(line -> !line.startsWith("#")).toList();
            assertThat(now).as("the scripts of this version, which released-scripts.txt gets after a release").containsAll(released);
        }
    }

    @Test
    void migratesEveryModuleIntoAnotherSchema() throws Exception {
        assertThat(String.join("\n", SchemaMigrator.script("varde_alt")))
            .contains("varde_alt.schedule", "varde_alt.rate_limit_bucket")
            .doesNotContain("varde.");
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase()) {
            SchemaMigrator.migrate(db.dataSource(), "varde_alt");
            SchemaMigrator.migrate(db.dataSource(), "varde_alt"); // nothing left to apply
            assertThat(rows(db.dataSource(), "SELECT version FROM varde_alt.schema_version ORDER BY version"))
                .containsExactly("1", "2", "5", "6");
            assertThat(rows(db.dataSource(), "SELECT to_regclass('varde.run_queue') IS NULL")).containsExactly("t");
        }
    }

    @Test
    void oneFlywayLocationAndHistoryTableCreateTheSameSchema() throws Exception {
        List<String> expected = builtInSchema();
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase()) {
            var result = Flyway.configure()
                .dataSource(db.dataSource())
                .locations(SchemaMigrator.FLYWAY_LOCATION)
                .load()
                .migrate();
            assertThat(result.migrationsExecuted).isEqualTo(SchemaMigrator.scriptNames().size());
            assertThat(describe(db.dataSource())).containsExactlyElementsOf(expected);
            assertThat(rows(db.dataSource(), "SELECT version FROM varde.schema_version ORDER BY version"))
                .containsExactly("1", "2", "5", "6");
            // Varde's own migrator then has nothing left to do
            SchemaMigrator.migrate(db.dataSource());
            assertThat(describe(db.dataSource())).containsExactlyElementsOf(expected);
        }
    }

    @Test
    void oneLiquibaseChangelogCreatesTheSameSchema() throws Exception {
        List<String> expected = builtInSchema("varde");
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase();
             Connection conn = db.dataSource().getConnection()) {
            Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(conn));
            Scope.child(Scope.Attr.resourceAccessor.name(), new ClassLoaderResourceAccessor(), () ->
                new CommandScope(UpdateCommandStep.COMMAND_NAME)
                    .addArgumentValue(DbUrlConnectionArgumentsCommandStep.DATABASE_ARG, database)
                    .addArgumentValue(UpdateCommandStep.CHANGELOG_FILE_ARG,
                        SchemaMigrator.LIQUIBASE_CHANGELOG.substring("classpath:".length()))
                    .execute());
            assertThat(describe(db.dataSource(), "varde")).containsExactlyElementsOf(expected);
            assertThat(rows(db.dataSource(), "SELECT version FROM varde.schema_version ORDER BY version"))
                .containsExactly("1", "2", "5", "6");
            SchemaMigrator.check(db.dataSource(), "varde");
        }
    }

    @Test
    void liquibaseChangelogMigratesEveryModuleIntoCustomSchema() throws Exception {
        String schema = "orders_q";
        List<String> expected = builtInSchema(schema);
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase();
             Connection conn = db.dataSource().getConnection()) {
            Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(conn));
            ChangeLogParameters params = new ChangeLogParameters(database);
            params.set("varde.schema", schema);
            Scope.child(Scope.Attr.resourceAccessor.name(), new ClassLoaderResourceAccessor(), () ->
                new CommandScope(UpdateCommandStep.COMMAND_NAME)
                    .addArgumentValue(DbUrlConnectionArgumentsCommandStep.DATABASE_ARG, database)
                    .addArgumentValue(UpdateCommandStep.CHANGELOG_FILE_ARG,
                        SchemaMigrator.LIQUIBASE_CHANGELOG.substring("classpath:".length()))
                    .addArgumentValue(DatabaseChangelogCommandStep.CHANGELOG_PARAMETERS, params)
                    .execute());
            assertThat(describe(db.dataSource(), schema)).containsExactlyElementsOf(expected);
            assertThat(rows(db.dataSource(), "SELECT version FROM orders_q.schema_version ORDER BY version"))
                .containsExactly("1", "2", "5", "6");
            assertThat(rows(db.dataSource(), "SELECT to_regclass('varde.run_queue') IS NULL")).containsExactly("t");
            assertThat(rows(db.dataSource(), "SELECT to_regclass('orders_q.task_view') IS NOT NULL")).containsExactly("t");
            SchemaMigrator.check(db.dataSource(), schema);
        }
    }

    @Test
    void flywayJavaMigrationsMigrateEveryModuleIntoCustomSchema() throws Exception {
        String schema = "orders_q";
        List<String> expected = builtInSchema(schema);
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase()) {
            JavaMigration[] migrations = SchemaMigrator.scripts(schema).stream()
                .map(s -> new JavaMigration() {
                    @Override
                    public MigrationVersion getVersion() {
                        return MigrationVersion.fromVersion(String.valueOf(s.version()));
                    }

                    @Override
                    public String getDescription() {
                        return s.description();
                    }

                    @Override
                    public Integer getChecksum() {
                        return s.sql().hashCode();
                    }

                    @Override
                    public boolean canExecuteInTransaction() {
                        return true;
                    }

                    @Override
                    public void migrate(Context context) throws Exception {
                        try (Statement st = context.getConnection().createStatement()) {
                            st.execute(s.sql());
                        }
                    }
                })
                .toArray(JavaMigration[]::new);

            var result = Flyway.configure()
                .dataSource(db.dataSource())
                .javaMigrations(migrations)
                .load()
                .migrate();
            assertThat(result.migrationsExecuted).isEqualTo(SchemaMigrator.scriptNames().size());
            assertThat(describe(db.dataSource(), schema)).containsExactlyElementsOf(expected);
            assertThat(rows(db.dataSource(), "SELECT version FROM orders_q.schema_version ORDER BY version"))
                .containsExactly("1", "2", "5", "6");
            assertThat(rows(db.dataSource(), "SELECT to_regclass('varde.run_queue') IS NULL")).containsExactly("t");
            SchemaMigrator.check(db.dataSource(), schema);
        }
    }

    /** A database without Varde's schema (the test kit's databases come migrated). */
    private static EmbeddedVardePostgres.TestDatabase emptyDatabase() throws Exception {
        EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
        try (Connection conn = db.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("DROP SCHEMA varde CASCADE");
        }
        return db;
    }

    private static List<String> builtInSchema() throws Exception {
        return builtInSchema("varde");
    }

    private static List<String> builtInSchema(String schema) throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = emptyDatabase()) {
            SchemaMigrator.migrate(db.dataSource(), schema);
            return describe(db.dataSource(), schema);
        }
    }

    /** Every column, view, and index in {@code schema}. */
    private static List<String> describe(DataSource dataSource) throws Exception {
        return describe(dataSource, "varde");
    }

    private static List<String> describe(DataSource dataSource, String schema) throws Exception {
        List<String> out = new ArrayList<>(rows(dataSource, """
            SELECT table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable
              FROM information_schema.columns
             WHERE table_schema = '""" + schema + """
            '
             ORDER BY table_name, column_name"""));
        out.addAll(rows(dataSource, "SELECT indexdef FROM pg_indexes WHERE schemaname = '" + schema + "' ORDER BY indexname"));
        return out;
    }

    private static List<String> rows(DataSource dataSource, String sql) throws Exception {
        List<String> out = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return out;
    }
}
