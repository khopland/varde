package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives a whole worker lifecycle through the public SQL wrappers only (no JVM node at all), as a
 * non-JVM worker would: register, heartbeat, claim, fail with retry, housekeep, complete with fencing,
 * dead-node requeue, dead-lettering, and unregister.
 */
class SqlWorkerProtocolTest {

    private static final String TOPIC = "sql-jobs";

    @Test
    void publicSqlWrappersRunTheFullWorkerProtocolWithoutAJvmNode() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(true);
            long nodeA = queryLong(conn, "SELECT varde.register_node('sql-a', 30000)");
            long nodeB = queryLong(conn, "SELECT varde.register_node('sql-b', 30000)");

            long t1 = queryLong(conn, "SELECT varde.push('" + TOPIC + "', 'k1', '\\x31'::bytea, 'text')");
            long t2 = queryLong(conn, "SELECT varde.push('" + TOPIC + "', 'k2', '\\x32'::bytea, 'text', "
                + "p_run_at => now() + interval '300 milliseconds')");

            // Only the ready task is claimable; the delayed one waits for housekeeping
            assertThat(claim(conn, nodeA, 10)).containsExactly(Map.entry(t1, 1));

            // Retryable failure: applied=true, dead=false, next_run set; stale complete and fail are fenced
            try (ResultSet rs = query(conn, "SELECT applied, dead, next_run FROM varde.fail(" + nodeA + ", " + t1 + ", 1, 'boom', false, 200)")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1)).isTrue();
                assertThat(rs.getBoolean(2)).isFalse();
                assertThat(rs.getTimestamp(3)).isNotNull();
            }
            try (ResultSet rs = query(conn, "SELECT applied, dead, next_run FROM varde.fail(" + nodeA + ", " + t1 + ", 1, 'stale', false, 200)")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1)).isFalse();
                assertThat(rs.getBoolean(2)).isFalse();
                assertThat(rs.getTimestamp(3)).isNull();
            }
            assertThat(queryBool(conn, "SELECT varde.complete(" + nodeA + ", " + t1 + ", 1)")).isFalse();
            assertThat(state(conn, t1)).isEqualTo("scheduled");

            // Heartbeat keeps the lease; housekeeping promotes both tasks once they are due
            assertThat(queryBool(conn, "SELECT alive FROM varde.heartbeat(" + nodeA + ", 30000)")).isTrue();
            Thread.sleep(400);
            try (ResultSet rs = query(conn, "SELECT promoted, expired_ttl, requeued, next_wake_at FROM varde.housekeep()")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(2);
                assertThat(rs.getInt(3)).isZero();
            }

            assertThat(claim(conn, nodeA, 10)).containsExactly(Map.entry(t1, 2), Map.entry(t2, 1));
            assertThat(queryBool(conn, "SELECT varde.complete(" + nodeA + ", " + t1 + ", 2)")).isTrue();

            // Node A stops heart-beating while holding t2: housekeeping hands t2 to node B, and A's late
            // completion with its stale claim is refused
            exec(conn, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + nodeA);
            assertThat(queryBool(conn, "SELECT alive FROM varde.heartbeat(" + nodeA + ", 30000)")).isFalse();
            try (ResultSet rs = query(conn, "SELECT requeued FROM varde.housekeep()")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
            assertThat(claim(conn, nodeA, 10)).isEmpty();
            assertThat(claim(conn, nodeB, 10)).containsExactly(Map.entry(t2, 2));
            assertThat(queryBool(conn, "SELECT varde.complete(" + nodeA + ", " + t2 + ", 1)")).isFalse();
            assertThat(queryBool(conn, "SELECT varde.complete(" + nodeB + ", " + t2 + ", 2)")).isTrue();

            // A permanent failure dead-letters immediately (applied=true, dead=true, next_run=null)
            long t3 = queryLong(conn, "SELECT varde.push('" + TOPIC + "', 'k3', '\\x33'::bytea, 'text')");
            assertThat(claim(conn, nodeB, 10)).containsExactly(Map.entry(t3, 1));
            try (ResultSet rs = query(conn, "SELECT applied, dead, next_run FROM varde.fail(" + nodeB + ", " + t3 + ", 1, 'fatal', true)")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1)).isTrue();
                assertThat(rs.getBoolean(2)).isTrue();
                assertThat(rs.getTimestamp(3)).isNull();
            }

            assertThat(state(conn, t1)).isEqualTo("succeeded");
            assertThat(state(conn, t2)).isEqualTo("succeeded");
            assertThat(state(conn, t3)).isEqualTo("dead_letter");
            assertThat(queryLong(conn, "SELECT count(*) FROM varde.run_queue")).isZero();

            exec(conn, "SELECT varde.unregister_node(" + nodeB + ")");
            assertThat(queryBool(conn, "SELECT alive FROM varde.heartbeat(" + nodeB + ", 30000)")).isFalse();
        }
    }

    /** Claims up to {@code limit} tasks and returns task id -> claim token, in claim order. */
    private static List<Map.Entry<Long, Integer>> claim(Connection conn, long nodeId, int limit) throws SQLException {
        List<Map.Entry<Long, Integer>> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT task_id, claims FROM varde.claim(?, ?, ?)")) {
            ps.setString(1, TOPIC);
            ps.setLong(2, nodeId);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(Map.entry(rs.getLong(1), rs.getInt(2)));
                }
            }
        }
        return out;
    }

    private static String state(Connection conn, long taskId) throws SQLException {
        try (ResultSet rs = query(conn, "SELECT state FROM varde.task_view WHERE id = " + taskId)) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    private static ResultSet query(Connection conn, String sql) throws SQLException {
        Statement st = conn.createStatement();
        st.closeOnCompletion();
        return st.executeQuery(sql);
    }

    private static long queryLong(Connection conn, String sql) throws SQLException {
        try (ResultSet rs = query(conn, sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static boolean queryBool(Connection conn, String sql) throws SQLException {
        try (ResultSet rs = query(conn, sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getBoolean(1);
        }
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
