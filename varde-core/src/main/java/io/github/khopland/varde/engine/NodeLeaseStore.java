package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.TickResult;

/**
 * Worker node registration, lease renewal heartbeat, and live-node orphan requeue.
 */
final class NodeLeaseStore {

    private final DbClock clock;
    private final BatchStore batches;

    NodeLeaseStore(DbClock clock, BatchStore batches) {
        this.clock = clock;
        this.batches = batches;
    }

    long registerNode(Connection conn, String name, Duration lease) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        String sql = Sql.load("node/register_node");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setString(2, name);
            ps.setLong(3, lease.toMillis());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    int unregisterNode(Connection conn, long nodeId) throws SQLException {
        return unregisterNodeWithWoken(conn, nodeId).affected();
    }

    PostgresProtocol.TopicEffect unregisterNodeWithWoken(Connection conn, long nodeId) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        String sql = Sql.load("node/unregister_node");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, nodeId);
            ps.setLong(4, nodeId);
            ps.setLong(5, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                int requeued = rs.getInt(1);
                // Cancelled tasks of batches: complete the batches they were the last pending members of
                Set<Integer> woken = batches.completeReady(conn, rs, 2);
                return new PostgresProtocol.TopicEffect(requeued, woken);
            }
        }
    }

    /** 1-RTT heartbeat: renew the lease, then read this node's active rows and cancel flags. */
    static final String SQL_TICK = Sql.load("node/tick_head") + Sql.load("node/tick_tail");

    private static final HotPlan.Pinned TICK = HotPlan.pin(SQL_TICK);

    /**
     * Heartbeat in a single statement (1 wire RTT when run with {@code autoCommit = true}): lease renewal
     * and active-task / cancel-flag read, all gated on the renewal succeeding.
     */
    TickResult nodeTick(Connection conn, long nodeId, Duration lease) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        boolean alive = false;
        Instant now = null;
        Set<Long> cancelled = new HashSet<>();
        List<Long> activeIdList = new ArrayList<>();
        List<Integer> activeClaimList = new ArrayList<>();
        try (PreparedStatement ps = HotPlan.prepare(conn, TICK)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, lease.toMillis());
            ps.setLong(3, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    alive = rs.getBoolean(1);
                    now = rs.getTimestamp(2).toInstant();
                    long taskId = rs.getLong(3);
                    if (rs.wasNull()) {
                        continue;
                    }
                    activeIdList.add(taskId);
                    activeClaimList.add(rs.getInt(4));
                    if (rs.getBoolean(5)) {
                        cancelled.add(taskId);
                    }
                }
            }
        }
        if (now == null) {
            throw new SQLException("Heartbeat statement returned no row");
        }
        if (!alive) {
            return new TickResult(false, now, Set.of(), new long[0], new int[0]);
        }
        long[] activeIds = new long[activeIdList.size()];
        int[] activeClaims = new int[activeClaimList.size()];
        for (int i = 0; i < activeIds.length; i++) {
            activeIds[i] = activeIdList.get(i);
            activeClaims[i] = activeClaimList.get(i);
        }
        return new TickResult(true, now, cancelled, activeIds, activeClaims);
    }

    int requeueOrphans(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return requeueOrphansWithWoken(conn, nodeId, taskIds, claims).affected();
    }

    PostgresProtocol.TopicEffect requeueOrphansWithWoken(
        Connection conn, long nodeId, long[] taskIds, int[] claims
    ) throws SQLException {
        if (taskIds.length == 0) {
            return new PostgresProtocol.TopicEffect(0, Set.of());
        }
        long offsetMicros = clock.offsetMicros();
        String sql = Sql.load("node/requeue_orphans");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            ps.setLong(4, offsetMicros);
            ps.setLong(5, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                int requeued = rs.getInt(1);
                Set<Integer> woken = batches.completeReady(conn, rs, 2);
                return new PostgresProtocol.TopicEffect(requeued, woken);
            }
        }
    }

    /**
     * Deletes up to {@code limit} node rows that stopped (or whose lease expired) more than {@code retention}
     * ago and that no claimed task still points at. Claimed ({@code state = 1}) rows are the only ones that
     * carry a {@code node_id}; every transition out of claimed clears it. Orphan reconciliation treats a
     * missing node like a dead one ({@code n.id IS NULL}), so even a racing zombie claim stays safe.
     */
    int pruneStoppedNodes(Connection conn, Duration retention, int limit) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        String sql = Sql.load("node/prune_stopped_nodes");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, retention.toMillis());
            ps.setInt(3, limit);
            return ps.executeUpdate();
        }
    }
}
