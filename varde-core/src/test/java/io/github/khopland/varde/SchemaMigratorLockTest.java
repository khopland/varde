package io.github.khopland.varde;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.engine.TestDb;
import java.sql.Connection;
import java.sql.ResultSet;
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

    /** Pushes go on while it pauses, but no other node tries to migrate. */
    @Test
    void itTriesAgainUntilTheTableIsFree() {
        AtomicInteger pauses = new AtomicInteger();
        SchemaMigrator.migrate(ds, "varde", Duration.ofMinutes(1), () -> {
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                conn.setAutoCommit(false);
                st.execute("LOCK TABLE varde.run_queue IN ROW EXCLUSIVE MODE NOWAIT");
                try (ResultSet rs = st.executeQuery("SELECT pg_try_advisory_xact_lock(1003, 0)")) {
                    rs.next();
                    assertThat(rs.getBoolean(1)).isFalse();
                }
                conn.rollback();
                if (pauses.incrementAndGet() == 2) {
                    other.commit();
                }
            } catch (SQLException e) {
                throw new AssertionError(e);
            }
        });
        assertThat(pauses).hasValue(2);
        SchemaMigrator.check(ds, "varde");
    }

    @Test
    void itGivesUpAndSaysWhereToLook() {
        AtomicInteger pauses = new AtomicInteger();
        assertThatThrownBy(() -> SchemaMigrator.migrate(ds, "varde", Duration.ZERO, pauses::incrementAndGet))
            .isInstanceOf(VardeException.class).hasMessageContainingAll("\"varde\"", "pg_stat_activity");
        assertThat(pauses).as("before the next node may try").hasValue(1);
    }

    private void run(String sql) throws SQLException {
        try (Statement st = other.createStatement()) {
            st.execute(sql);
        }
    }
}
