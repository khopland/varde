package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.SchemaMigrator;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A node starts only on tables that it can work with, and says what is wrong otherwise. */
class SchemaCompatibilityTest {

    private HikariDataSource ds;

    @BeforeEach
    void setUp() throws Exception {
        ds = TestDb.createEmpty(4);
    }

    @AfterEach
    void tearDown() {
        ds.close();
    }

    @Test
    void tablesThatANewerVersionOnlyAddedToAreFine() throws SQLException {
        SchemaMigrator.migrate(ds);
        run("INSERT INTO varde.schema_version (version, needs, module, description) VALUES (900, 1, 'varde-core', 'only adds')");

        try (Varde varde = varde(true)) {
            varde.start();
            assertThat(varde.isRunning()).isTrue();
        }
    }

    @Test
    void refusesTablesThatANewerVersionChanged() throws SQLException {
        SchemaMigrator.migrate(ds);
        run("INSERT INTO varde.schema_version (version, needs, module, description) VALUES (900, 900, 'varde-core', 'breaks')");

        int latestCoreVersion = SchemaMigrator.scripts("varde").stream()
            .filter(s -> s.module().equals("varde-core"))
            .mapToInt(SchemaMigrator.SchemaScript::version).max().orElseThrow();
        try (Varde varde = varde(true)) {
            assertThatThrownBy(varde::start).isInstanceOfSatisfying(VardeSetupException.class, e -> {
                assertThat(e.diagnostic()).isNotNull();
                assertThat(e.diagnostic().code()).isEqualTo("VRD-E104");
                assertThat(e.problem()).contains("varde-core", "script 900", "up to script " + latestCoreVersion);
                assertThat(e.action()).contains("Upgrade");
            });
            assertThat(varde.isRunning()).isFalse();
        }
    }

    @Test
    void aModuleThatThisNodeDoesNotHaveMayChangeItsTables() throws SQLException {
        SchemaMigrator.migrate(ds);
        run("INSERT INTO varde.schema_version (version, needs, module, description) VALUES (900, 900, 'varde-other', 'breaks')");

        try (Varde varde = varde(true)) {
            varde.start();
            assertThat(varde.isRunning()).isTrue();
        }
    }

    @Test
    void saysWhichScriptsHaveNotRun() throws SQLException {
        try (Varde varde = varde(false)) {
            assertThatThrownBy(varde::start).isInstanceOfSatisfying(VardeSetupException.class, e -> {
                assertThat(e.diagnostic()).isNotNull();
                assertThat(e.diagnostic().code()).isEqualTo("VRD-E103");
                assertThat(e.problem()).contains("V001__varde_schema.sql");
                assertThat(e.action()).contains("migrateSchema(true)", "varde.migrate-schema=true");
            });

            SchemaMigrator.migrate(ds);
            varde.start();
            assertThat(varde.isRunning()).isTrue();
        }
    }

    @Test
    void refusesTheTablesOfAnOldVersionAlsoWhenItDoesNotMigrate() throws SQLException {
        run("CREATE SCHEMA varde; CREATE TABLE varde.dead_letter (id bigint); CREATE TABLE varde.schema_version (version int)");

        try (Varde varde = varde(false)) {
            assertThatThrownBy(varde::start).isInstanceOfSatisfying(VardeSetupException.class, e -> {
                assertThat(e.diagnostic()).isNotNull();
                assertThat(e.diagnostic().code()).isEqualTo("VRD-E105");
                assertThat(e.problem()).contains("Varde 0.3 or older");
            });
        }
    }

    /** Its first script has the number of the one of today, so the versions that are recorded don't tell them apart. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void refusesTheTablesOfVersion03(boolean migrate) throws SQLException {
        SchemaMigrator.migrate(ds);
        run("ALTER TABLE varde.topic DROP COLUMN concurrency; ALTER TABLE varde.task_outcome DROP COLUMN error_signature");

        try (Varde varde = varde(migrate)) {
            assertThatThrownBy(varde::start).isInstanceOfSatisfying(VardeSetupException.class, e -> {
                assertThat(e.problem()).contains("Varde 0.3 or older");
                assertThat(e.action()).contains("drop the schema", "varde.schema=");
            });
        }
        run("DROP SCHEMA varde CASCADE"); // what the message says to do
        try (Varde varde = varde(true)) {
            varde.start();
            assertThat(varde.isRunning()).isTrue();
        }
    }

    private Varde varde(boolean migrate) {
        return Varde.builder(ds).nodeName("node").migrateSchema(migrate).listenNotifications(false).build();
    }

    private void run(String sql) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
