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
        long offsetMicros = clock.offsetMicros();
        String sql = Sql.load("node/unregister_node");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, nodeId);
            ps.setLong(4, nodeId);
            return ps.executeUpdate();
        }
    }

    /**
     * Shared head of both heartbeat variants: the lease renewal. Every later CTE is gated on
     * {@code (SELECT r.id FROM renew r)}, which is {@code NULL} when the node was stopped or its lease had
     * already expired, so a fenced node flushes no progress and sees no active rows.
     */
    private static final String SQL_TICK_HEAD = Sql.load("node/tick_head");

    private static final String SQL_TICK_TAIL = Sql.load("node/tick_tail");

    /** 1-RTT heartbeat: renew the lease, then read this node's active rows and cancel flags. */
    static final String SQL_TICK = SQL_TICK_HEAD + SQL_TICK_TAIL;

    /**
     * 1-RTT heartbeat with a progress flush: renew, apply the buffered progress updates (fenced on
     * {@code (task_id, claims, node_id, state = 1)}), then read the active rows. The flush and the read share
     * the statement snapshot; the read never looks at progress columns, so their relative order is irrelevant.
     */
    static final String SQL_TICK_WITH_PROGRESS = SQL_TICK_HEAD + Sql.load("node/tick_with_progress") + SQL_TICK_TAIL;

    private static final HotPlan.Pinned TICK = HotPlan.pin(SQL_TICK);
    private static final HotPlan.Pinned TICK_WITH_PROGRESS = HotPlan.pin(SQL_TICK_WITH_PROGRESS);

    /**
     * Heartbeat in a single statement (1 wire RTT when run with {@code autoCommit = true}): lease renewal,
     * optional progress flush and active-task / cancel-flag read, all gated on the renewal succeeding.
     */
    TickResult nodeTick(Connection conn, long nodeId, Duration lease, List<ProgressUpdate> progress)
            throws SQLException {
        long offsetMicros = clock.offsetMicros();
        boolean withProgress = !progress.isEmpty();
        boolean alive = false;
        Instant now = null;
        Set<Long> cancelled = new HashSet<>();
        List<Long> activeIdList = new ArrayList<>();
        List<Integer> activeClaimList = new ArrayList<>();
        try (PreparedStatement ps = HotPlan.prepare(conn, withProgress ? TICK_WITH_PROGRESS : TICK)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, lease.toMillis());
            ps.setLong(3, nodeId);
            if (withProgress) {
                bindProgress(conn, ps, 4, progress);
            }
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

    private static void bindProgress(Connection conn, PreparedStatement ps, int firstIndex, List<ProgressUpdate> progress)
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
        ps.setArray(firstIndex, conn.createArrayOf("bigint", ids));
        ps.setArray(firstIndex + 1, conn.createArrayOf("int4", claims));
        ps.setArray(firstIndex + 2, conn.createArrayOf("int2", pcts));
        ps.setArray(firstIndex + 3, conn.createArrayOf("text", msgs));
    }

    int requeueOrphans(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = Sql.load("node/requeue_orphans");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            return ps.executeUpdate();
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
