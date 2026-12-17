package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link HotPlan} settings reach the pinned statement over the extended protocol the engine uses, apply to that
 * statement only, and keep a prepared statement on its generic plan.
 */
class HotPlanTest {

    private static final String SHOW = """
        SELECT current_setting('plan_cache_mode'), current_setting('enable_bitmapscan'), current_setting('jit')""";

    private static EmbeddedPostgres pg;

    @BeforeAll
    static void start() throws Exception {
        pg = EmbeddedPostgres.builder().start();
    }

    @AfterAll
    static void stop() throws Exception {
        if (pg != null) {
            pg.close();
        }
    }

    private static Connection connect(int prepareThreshold) throws SQLException {
        return DriverManager.getConnection(
            "jdbc:postgresql://localhost:" + pg.getPort() + "/postgres?prepareThreshold=" + prepareThreshold,
            "postgres", "");
    }

    @Test
    void settingsApplyToThePinnedStatementOnly() throws Exception {
        try (Connection conn = connect(5); Statement st = conn.createStatement()) {
            conn.setAutoCommit(true);
            assertThat(pinnedSettings(conn)).isEqualTo("force_generic_plan/off/off");
            assertThat(sessionSettings(conn)).isEqualTo("auto/on/on");

            // In a transaction, what runs after the pinned statement (commit hooks) sees the caller's settings,
            // including ones the caller changed for its session or transaction.
            st.execute("SET plan_cache_mode = force_custom_plan");
            conn.setAutoCommit(false);
            st.execute("SET LOCAL enable_bitmapscan = off");
            assertThat(pinnedSettings(conn)).isEqualTo("force_generic_plan/off/off");
            assertThat(sessionSettings(conn)).isEqualTo("force_custom_plan/off/on");
            assertThat(pinnedSettings(conn)).isEqualTo("force_generic_plan/off/off");
            assertThat(sessionSettings(conn)).isEqualTo("force_custom_plan/off/on");
            conn.commit();
            assertThat(sessionSettings(conn)).isEqualTo("force_custom_plan/on/on");
            conn.rollback();
        }
    }

    @Test
    void aFailingPinnedStatementLeavesTheCallerSettings() throws Exception {
        try (Connection conn = connect(5); Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            st.execute("SAVEPOINT before_pinned");
            try (PreparedStatement ps = HotPlan.prepare(conn, HotPlan.pin("SELECT 1 / 0"))) {
                assertThatThrownBy(() -> HotPlan.executeQuery(ps)).isInstanceOf(SQLException.class);
            }
            st.execute("ROLLBACK TO SAVEPOINT before_pinned");
            assertThat(sessionSettings(conn)).isEqualTo("auto/on/on");
            conn.rollback();
        }
    }

    @Test
    void updateCountComesFromThePinnedStatement() throws Exception {
        try (Connection conn = connect(5); Statement st = conn.createStatement()) {
            st.execute("CREATE TEMP TABLE hot_plan_rows AS SELECT g FROM generate_series(1, 3) g");
            HotPlan.Pinned delete = HotPlan.pin("DELETE FROM hot_plan_rows WHERE g <= ?");
            try (PreparedStatement ps = HotPlan.prepare(conn, delete)) {
                ps.setInt(1, 1);
                assertThat(HotPlan.executeUpdate(ps)).isEqualTo(1);
            }
            conn.setAutoCommit(false);
            try (PreparedStatement ps = HotPlan.prepare(conn, delete)) {
                ps.setInt(1, 3);
                assertThat(HotPlan.executeUpdate(ps)).isEqualTo(2);
            }
            conn.rollback();
        }
    }

    @Test
    void preparedStatementNeverGetsACustomPlan() throws Exception {
        String sql = "SELECT count(*) FROM pg_class WHERE relpages > ? /* hot-plan-test */";
        try (Connection conn = connect(1)) {
            for (int i = 0; i < 8; i++) {
                try (PreparedStatement ps = HotPlan.prepare(conn, HotPlan.pin(sql))) {
                    ps.setInt(1, i);
                    try (ResultSet rs = HotPlan.executeQuery(ps)) {
                        assertThat(rs.next()).isTrue();
                    }
                }
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("""
                     SELECT generic_plans, custom_plans FROM pg_prepared_statements
                     WHERE statement LIKE '%hot-plan-test%' AND statement NOT LIKE '%pg_prepared_statements%'
                     """)) {
                assertThat(rs.next()).as("the claim statement is server-prepared").isTrue();
                assertThat(rs.getLong(2)).as("custom plans").isZero();
                assertThat(rs.getLong(1)).as("generic plans").isPositive();
            }
        }
    }

    private static String pinnedSettings(Connection conn) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, HotPlan.pin(SHOW));
             ResultSet rs = HotPlan.executeQuery(ps)) {
            rs.next();
            return rs.getString(1) + "/" + rs.getString(2) + "/" + rs.getString(3);
        }
    }

    private static String sessionSettings(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(SHOW)) {
            rs.next();
            return rs.getString(1) + "/" + rs.getString(2) + "/" + rs.getString(3);
        }
    }
}
