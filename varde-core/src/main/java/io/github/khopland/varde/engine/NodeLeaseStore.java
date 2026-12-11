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
        String sql = """
            WITH clk AS (
                SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
            )
            INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at)
            SELECT ?, clk.ts, clk.ts, clk.ts + (?::bigint * interval '1 millisecond')
            FROM clk
            RETURNING id
            """;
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
        String sql = """
            WITH clk AS (
                SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
            ),
            stop_node AS (
                UPDATE varde.node
                SET stopped_at = COALESCE(stopped_at, clk.ts),
                    expires_at = LEAST(expires_at, clk.ts)
                FROM clk
                WHERE id = ?
            )
            UPDATE varde.run_queue
            SET state            = 0,
                node_id          = NULL,
                progress         = NULL,
                progress_message = NULL,
                progress_at      = NULL
            WHERE node_id = ? AND state = 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, nodeId);
            return ps.executeUpdate();
        }
    }

    /**
     * Shared head of both heartbeat variants: the lease renewal. Every later CTE is gated on
     * {@code (SELECT r.id FROM renew r)}, which is {@code NULL} when the node was stopped or its lease had
     * already expired, so a fenced node flushes no progress and sees no active rows.
     */
    private static final String SQL_TICK_HEAD = """
        WITH clk AS (
            SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
        ),
        renew AS (
            UPDATE varde.node n
            SET heartbeat_at = clk.ts,
                expires_at   = clk.ts + (?::bigint * interval '1 millisecond')
            FROM clk
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > clk.ts
            RETURNING n.id
        ),
        """;

    private static final String SQL_TICK_TAIL = """
        active AS (
            SELECT q.task_id, q.claims, q.cancel_requested_at IS NOT NULL AS cancel_requested
            FROM varde.run_queue q
            WHERE q.node_id = (SELECT r.id FROM renew r)
              AND q.state = 1
        )
        SELECT (SELECT r.id FROM renew r) IS NOT NULL AS alive, clk.ts, a.task_id, a.claims, a.cancel_requested
        FROM clk
        LEFT JOIN active a ON true
        """;

    /** 1-RTT heartbeat: renew the lease, then read this node's active rows and cancel flags. */
    static final String SQL_TICK = SQL_TICK_HEAD + SQL_TICK_TAIL;

    /**
     * 1-RTT heartbeat with a progress flush: renew, apply the buffered progress updates (fenced on
     * {@code (task_id, claims, node_id, state = 1)}), then read the active rows. The flush and the read share
     * the statement snapshot; the read never looks at progress columns, so their relative order is irrelevant.
     */
    static final String SQL_TICK_WITH_PROGRESS = SQL_TICK_HEAD + """
        prog AS (
            UPDATE varde.run_queue q
            SET progress         = u.pct,
                progress_message = u.msg,
                progress_at      = (SELECT c.ts FROM clk c)
            FROM unnest(?::bigint[], ?::int4[], ?::int2[], ?::text[]) AS u(id, claims, pct, msg)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = (SELECT r.id FROM renew r)
              AND q.state   = 1
        ),
        """ + SQL_TICK_TAIL;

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
        try (PreparedStatement ps = conn.prepareStatement(withProgress ? SQL_TICK_WITH_PROGRESS : SQL_TICK)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, lease.toMillis());
            ps.setLong(3, nodeId);
            if (withProgress) {
                bindProgress(conn, ps, 4, progress);
            }
            try (ResultSet rs = ps.executeQuery()) {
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

    /**
     * Deletes up to {@code limit} node rows that stopped (or whose lease expired) more than {@code retention}
     * ago and that no claimed task still points at. Claimed ({@code state = 1}) rows are the only ones that
     * carry a {@code node_id}; every transition out of claimed clears it. Orphan reconciliation treats a
     * missing node like a dead one ({@code n.id IS NULL}), so even a racing zombie claim stays safe.
     */
    int pruneStoppedNodes(Connection conn, Duration retention, int limit) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        String sql = """
            WITH clk AS (
                SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')
                        - (?::bigint * interval '1 millisecond')) AS cutoff
            ),
            doomed AS (
                SELECT n.id
                FROM varde.node n, clk
                WHERE COALESCE(n.stopped_at, n.expires_at) < clk.cutoff
                  AND NOT EXISTS (
                      SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id AND q.state = 1
                  )
                ORDER BY n.id
                LIMIT ?
                FOR UPDATE OF n SKIP LOCKED
            )
            DELETE FROM varde.node n
            USING doomed d
            WHERE n.id = d.id
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, retention.toMillis());
            ps.setInt(3, limit);
            return ps.executeUpdate();
        }
    }
}
