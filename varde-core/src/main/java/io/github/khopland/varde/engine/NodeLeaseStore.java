package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.ProgressUpdate;
import io.github.khopland.varde.engine.PostgresProtocol.TickResult;

import org.jspecify.annotations.Nullable;

/**
 * Worker node registration, lease renewal heartbeat, progress flushing, and live-node orphan requeue.
 */
final class NodeLeaseStore {

    private final DbClock clock;

    NodeLeaseStore(DbClock clock) {
        this.clock = clock;
    }

    long registerNode(Connection conn, String name, Duration lease) throws SQLException {
        Instant now = clock.clockNow(conn);
        Instant expiresAt = now.plus(lease);
        String sql = """
            INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at)
            VALUES (?, ?, ?, ?)
            RETURNING id
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setTimestamp(4, Timestamp.from(expiresAt));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    int unregisterNode(Connection conn, long nodeId) throws SQLException {
        Instant now = clock.clockNow(conn);
        String stopNodeSql = """
            UPDATE varde.node
            SET stopped_at = COALESCE(stopped_at, ?),
                expires_at = LEAST(expires_at, ?)
            WHERE id = ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(stopNodeSql)) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setTimestamp(2, ts);
            ps.setLong(3, nodeId);
            ps.executeUpdate();
        }
        String requeueSql = """
            UPDATE varde.run_queue
            SET state            = 0,
                node_id          = NULL,
                progress         = NULL,
                progress_message = NULL,
                progress_at      = NULL
            WHERE node_id = ? AND state = 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(requeueSql)) {
            ps.setLong(1, nodeId);
            return ps.executeUpdate();
        }
    }

    TickResult nodeTick(Connection conn, long nodeId, Duration lease, List<ProgressUpdate> progress)
            throws SQLException {
        Instant now = clock.clockNow(conn);
        Instant newExpires = now.plus(lease);

        String renewSql = """
            UPDATE varde.node
            SET heartbeat_at = ?,
                expires_at   = ?
            WHERE id = ?
              AND stopped_at IS NULL
              AND expires_at > ?
            """;
        int updated;
        try (PreparedStatement ps = conn.prepareStatement(renewSql)) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setTimestamp(2, Timestamp.from(newExpires));
            ps.setLong(3, nodeId);
            ps.setTimestamp(4, Timestamp.from(now));
            updated = ps.executeUpdate();
        }
        if (updated == 0) {
            return new TickResult(false, now, Set.of(), new long[0], new int[0]);
        }

        if (!progress.isEmpty()) {
            flushProgress(conn, nodeId, progress, now);
        }

        String activeSql = """
            SELECT task_id, claims, cancel_requested_at IS NOT NULL AS cancel_requested
            FROM varde.run_queue
            WHERE node_id = ? AND state = 1
            """;
        Set<Long> cancelled = new HashSet<>();
        java.util.List<Long> activeIdList = new java.util.ArrayList<>();
        java.util.List<Integer> activeClaimList = new java.util.ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(activeSql)) {
            ps.setLong(1, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long taskId = rs.getLong(1);
                    int claims = rs.getInt(2);
                    boolean cancelReq = rs.getBoolean(3);
                    activeIdList.add(taskId);
                    activeClaimList.add(claims);
                    if (cancelReq) {
                        cancelled.add(taskId);
                    }
                }
            }
        }
        long[] activeIds = new long[activeIdList.size()];
        int[] activeClaims = new int[activeClaimList.size()];
        for (int i = 0; i < activeIds.length; i++) {
            activeIds[i] = activeIdList.get(i);
            activeClaims[i] = activeClaimList.get(i);
        }
        return new TickResult(true, now, cancelled, activeIds, activeClaims);
    }

    private static void flushProgress(Connection conn, long nodeId, List<ProgressUpdate> progress, Instant now)
            throws SQLException {
        int n = progress.size();
        Long[] ids = new Long[n];
        Integer[] claims = new Integer[n];
        Short[] pcts = new Short[n];
        @Nullable String[] msgs = new @Nullable String[n];
        for (int i = 0; i < n; i++) {
            ProgressUpdate p = progress.get(i);
            ids[i] = p.taskId();
            claims[i] = p.claimToken();
            pcts[i] = (short) p.percent();
            msgs[i] = p.message();
        }
        String sql = """
            UPDATE varde.run_queue q
            SET progress         = u.pct,
                progress_message = u.msg,
                progress_at      = ?
            FROM unnest(?, ?, ?, ?) AS u(id, claims, pct, msg)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setArray(2, conn.createArrayOf("bigint", ids));
            ps.setArray(3, conn.createArrayOf("int4", claims));
            ps.setArray(4, conn.createArrayOf("int2", pcts));
            ps.setArray(5, conn.createArrayOf("text", msgs));
            ps.setLong(6, nodeId);
            ps.executeUpdate();
        }
    }

    int requeueOrphans(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = """
            UPDATE varde.run_queue q
            SET state            = 0,
                node_id          = NULL,
                lease_requeues   = q.lease_requeues + 1,
                progress         = NULL,
                progress_message = NULL,
                progress_at      = NULL
            FROM unnest(?, ?) AS u(id, claims)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            return ps.executeUpdate();
        }
    }
}
