package io.github.khopland.varde;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.engine.TestDb;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A script that has to wait for a table lets the others through, who would otherwise wait behind it. */
class SchemaMigratorLockTest {

    private static final Duration SHORT = Duration.ofMillis(20);

    private HikariDataSource ds;
    private Connection other;

    @BeforeEach
    void aScriptIsLeftAndAnotherTransactionUsesItsTable() throws Exception {
        ds = TestDb.createEmpty(4);
        SchemaMigrator.migrate(ds);
        other = ds.getConnection();
        run("DELETE FROM varde.schema_version WHERE version = 1");
        other.setAutoCommit(false);
        run("LOCK TABLE varde.run_queue IN ROW EXCLUSIVE MODE");
    }

    @AfterEach
    void tearDown() throws SQLException {
        other.close();
        ds.close();
    }

    @Test
    void itTriesAgainUntilTheTableIsFree() {
        AtomicInteger pauses = new AtomicInteger();
        SchemaMigrator.migrate(ds, "varde", SHORT, 5, () -> {
            if (pauses.incrementAndGet() == 2) {
                commitOther();
            }
        });
        assertThat(pauses).hasValue(2);
        SchemaMigrator.check(ds, "varde");
    }

    @Test
    void itGivesUpAndSaysWhereToLook() {
        AtomicInteger pauses = new AtomicInteger();
        assertThatThrownBy(() -> SchemaMigrator.migrate(ds, "varde", SHORT, 3, pauses::incrementAndGet))
            .isInstanceOf(VardeException.class).hasMessageContainingAll("\"varde\"", "3 attempts", "pg_stat_activity");
        assertThat(pauses).hasValue(2);
    }

    private void commitOther() {
        try {
            other.commit();
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private void run(String sql) throws SQLException {
        try (Statement st = other.createStatement()) {
            st.execute(sql);
        }
    }
}
