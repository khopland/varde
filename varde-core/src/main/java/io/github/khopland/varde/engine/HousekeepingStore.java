package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.HousekeepResult;

import org.jspecify.annotations.Nullable;

/**
 * Event-driven housekeeping in plain Java + SQL:
 * promotes due scheduled tasks, expires TTL-exceeded tasks, requeues active tasks of dead nodes
 * (dead-lettering suspected crash loops), marks expired nodes stopped, computes {@code next_wake_at},
 * and purges short-retention topic outcomes.
 */
final class HousekeepingStore {

    private final DbClock clock;

    HousekeepingStore(DbClock clock) {
        this.clock = clock;
    }

    HousekeepResult promoteAndExpire(Connection conn, int limit) throws SQLException {
        Instant txNow = clock.txNow(conn);
        Instant clockNow = clock.clockNow(conn);
        Set<Short> wokenTopics = new LinkedHashSet<>();

        // 1) Promote due scheduled tasks
        int promoted = promoteDueTasks(conn, txNow, limit, wokenTopics);

        // 2) Expire TTL-exceeded waiting tasks (expiring a waiting retry can unblock a SINGULAR key)
        int expiredTtl = expireTtlTasks(conn, txNow, limit, wokenTopics);

        // 3) Fenced requeue of dead/missing nodes' active tasks (with crash-loop guard)
        int requeued = requeueDeadNodeTasks(conn, txNow, clockNow, limit, wokenTopics);

        // 4) Mark expired nodes with zero remaining active tasks as stopped so next_wake_at never spins
        markExpiredNodesStopped(conn, clockNow);

        // 5) Reconcile any ready row whose lane_shard drifted from its topic's ordering (e.g. a push racing an ordering switch)
        reconcileMisalignedShards(conn, limit, wokenTopics);

        // 6) Compute next wake-up timestamp (min of next scheduled run_at, TTL expires_at, future node lease expiry)
        Instant nextWakeAt = computeNextWakeAt(conn, clockNow);
        Instant serverNow = clock.clockNow(conn);

        return new HousekeepResult(promoted, expiredTtl, requeued, nextWakeAt, serverNow, wokenTopics);
    }

    private static int promoteDueTasks(Connection conn, Instant now, int limit, Set<Short> wokenTopics)
            throws SQLException {
        String sql = """
            WITH due AS (
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.state = 2 AND q.run_at <= ?
                ORDER BY q.run_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            ),
            upd AS (
                UPDATE varde.run_queue q
                SET state      = 0,
                    lane_shard = CASE WHEN t.ordering = 1 THEN (hashtext(q.identifier) & 63)::smallint ELSE NULL::smallint END
                FROM due, varde.topic t
                WHERE q.task_id = due.task_id
                  AND t.id = q.topic_id
                RETURNING q.topic_id
            )
            SELECT topic_id, count(*)::int FROM upd GROUP BY topic_id
            """;
        int total = 0;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    wokenTopics.add(rs.getShort(1));
                    total += rs.getInt(2);
                }
            }
        }
        return total;
    }

    private static int expireTtlTasks(Connection conn, Instant now, int limit, Set<Short> wokenTopics)
            throws SQLException {
        String sql = """
            WITH exp AS (
                DELETE FROM varde.run_queue q
                WHERE q.task_id IN (
                    SELECT q2.task_id
                    FROM varde.run_queue q2
                    WHERE q2.state IN (0, 2)
                      AND q2.expires_at IS NOT NULL
                      AND q2.expires_at <= ?
                    ORDER BY q2.expires_at ASC
                    LIMIT ?
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
            ),
            ins AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                )
                SELECT e.task_id, e.created_at, ?, e.topic_id, e.identifier, 3, e.claims, e.failures
                FROM exp e
                RETURNING topic_id
            )
            SELECT topic_id, count(*)::int FROM ins GROUP BY topic_id
            """;
        int total = 0;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setInt(2, limit);
            ps.setTimestamp(3, ts);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    wokenTopics.add(rs.getShort(1));
                    total += rs.getInt(2);
                }
            }
        }
        return total;
    }

    private static int requeueDeadNodeTasks(
        Connection conn,
        Instant txNow,
        Instant clockNow,
        int limit,
        Set<Short> wokenTopics
    ) throws SQLException {
        String findSql = """
            SELECT
                q.task_id,
                q.claims,
                (q.lease_requeues >= GREATEST(5, t.retry_max_attempts)) AS crash_loop
            FROM varde.run_queue q
            JOIN varde.topic t ON t.id = q.topic_id
            LEFT JOIN varde.node n ON n.id = q.node_id
            WHERE q.state = 1
              AND (n.id IS NULL OR n.stopped_at IS NOT NULL OR n.expires_at <= ?)
            LIMIT ?
            """;
        List<Long> deadIds = new ArrayList<>();
        List<Integer> deadClaims = new ArrayList<>();
        List<Long> crashIds = new ArrayList<>();
        List<Integer> crashClaims = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(findSql)) {
            ps.setTimestamp(1, Timestamp.from(clockNow));
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long id = rs.getLong(1);
                    int claims = rs.getInt(2);
                    if (rs.getBoolean(3)) {
                        crashIds.add(id);
                        crashClaims.add(claims);
                    } else {
                        deadIds.add(id);
                        deadClaims.add(claims);
                    }
                }
            }
        }

        int requeued = 0;
        if (!deadIds.isEmpty()) {
            String requeueSql = """
                WITH upd AS (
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
                      AND q.state   = 1
                    RETURNING q.topic_id
                )
                SELECT topic_id, count(*)::int FROM upd GROUP BY topic_id
                """;
            try (PreparedStatement ps = conn.prepareStatement(requeueSql)) {
                ps.setArray(1, conn.createArrayOf("bigint", deadIds.toArray(Long[]::new)));
                ps.setArray(2, conn.createArrayOf("int4", deadClaims.toArray(Integer[]::new)));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        wokenTopics.add(rs.getShort(1));
                        requeued += rs.getInt(2);
                    }
                }
            }
        }

        if (!crashIds.isEmpty()) {
            String crashSql = """
                WITH dead AS (
                    DELETE FROM varde.run_queue q
                    USING unnest(?, ?) AS u(id, claims)
                    WHERE q.task_id = u.id AND q.claims = u.claims AND q.state = 1
                    RETURNING q.*
                ),
                ins AS (
                    INSERT INTO varde.dead_letter (
                        task_id, topic_id, identifier, claims, failures,
                        created_at, dead_at, content_type, payload, headers, system_meta, last_error,
                        parent_id, root_id
                    )
                    SELECT
                        d.task_id, d.topic_id, d.identifier, d.claims, d.failures,
                        d.created_at, ?, b.content_type, b.payload, b.headers, b.system_meta,
                        'Exceeded maximum claim limit (suspected crash loop)',
                        b.parent_id, b.root_id
                    FROM dead d
                    JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
                    RETURNING topic_id
                )
                SELECT DISTINCT topic_id FROM ins
                """;
            try (PreparedStatement ps = conn.prepareStatement(crashSql)) {
                ps.setArray(1, conn.createArrayOf("bigint", crashIds.toArray(Long[]::new)));
                ps.setArray(2, conn.createArrayOf("int4", crashClaims.toArray(Integer[]::new)));
                ps.setTimestamp(3, Timestamp.from(txNow));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        wokenTopics.add(rs.getShort(1));
                    }
                }
            }
        }
        return requeued;
    }

    private static void markExpiredNodesStopped(Connection conn, Instant clockNow) throws SQLException {
        String sql = """
            UPDATE varde.node n
            SET stopped_at = ?
            WHERE n.stopped_at IS NULL
              AND n.expires_at <= ?
              AND NOT EXISTS (
                  SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id AND q.state = 1
              )
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            Timestamp ts = Timestamp.from(clockNow);
            ps.setTimestamp(1, ts);
            ps.setTimestamp(2, ts);
            ps.executeUpdate();
        }
    }

    private static void reconcileMisalignedShards(Connection conn, int limit, Set<Short> wokenTopics)
            throws SQLException {
        String sql = """
            WITH misaligned_singular AS (
                SELECT q.task_id
                FROM varde.topic t
                JOIN varde.run_queue q ON q.topic_id = t.id AND q.state = 0 AND q.lane_shard IS NULL
                WHERE t.ordering = 1
                LIMIT ?
                FOR UPDATE OF q SKIP LOCKED
            ),
            misaligned_fifo AS (
                SELECT q.task_id
                FROM varde.topic t
                JOIN varde.run_queue q ON q.topic_id = t.id AND q.state = 0 AND q.lane_shard IS NOT NULL
                WHERE t.ordering = 0
                LIMIT ?
                FOR UPDATE OF q SKIP LOCKED
            ),
            repaired_singular AS (
                UPDATE varde.run_queue q
                SET lane_shard = (hashtext(q.identifier) & 63)::smallint
                FROM misaligned_singular m
                WHERE q.task_id = m.task_id
                RETURNING q.topic_id AS tid
            ),
            repaired_fifo AS (
                UPDATE varde.run_queue q
                SET lane_shard = NULL
                FROM misaligned_fifo m
                WHERE q.task_id = m.task_id
                RETURNING q.topic_id AS tid
            )
            SELECT DISTINCT tid FROM (
                SELECT tid FROM repaired_singular
                UNION ALL
                SELECT tid FROM repaired_fifo
            ) u
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, limit);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    wokenTopics.add(rs.getShort(1));
                }
            }
        }
    }

    private static @Nullable Instant computeNextWakeAt(Connection conn, Instant clockNow) throws SQLException {
        String sql = """
            SELECT LEAST(
                (SELECT min(q.run_at) FROM varde.run_queue q WHERE q.state = 2),
                (SELECT min(q.expires_at) FROM varde.run_queue q WHERE q.state IN (0, 2) AND q.expires_at IS NOT NULL),
                (SELECT min(n.expires_at) FROM varde.node n WHERE n.stopped_at IS NULL AND n.expires_at > ?)
            )
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(clockNow));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                Timestamp ts = rs.getTimestamp(1);
                return ts != null ? ts.toInstant() : null;
            }
        }
    }

    /**
     * Deletes outcomes (and their bodies) for topics whose retention is shorter than the shared partition
     * horizon. Pure DML so it also runs on DML-only deployments.
     */
    int purgeShortRetention(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 3)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return 0;
            }
        }

        Integer horizon;
        try (PreparedStatement ps = conn.prepareStatement("SELECT max(succeeded_retention_days) FROM varde.topic");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            horizon = rs.getObject(1, Integer.class);
        }
        if (horizon == null) {
            return 0;
        }

        Instant now = clock.txNow(conn);
        List<ShortRetentionTopic> topics = new ArrayList<>();
        String topicsSql = "SELECT id, succeeded_retention_days FROM varde.topic WHERE succeeded_retention_days < ? ORDER BY id";
        try (PreparedStatement ps = conn.prepareStatement(topicsSql)) {
            ps.setInt(1, horizon);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    topics.add(new ShortRetentionTopic(rs.getShort(1), rs.getInt(2)));
                }
            }
        }

        int total = 0;
        String deleteOutcomesSql = """
            WITH doomed AS (
                SELECT o.completed_at, o.task_id
                FROM varde.task_outcome o
                WHERE o.topic_id = ?
                  AND o.completed_at < ?
                ORDER BY o.completed_at
                LIMIT ?
            )
            DELETE FROM varde.task_outcome o
            USING doomed d
            WHERE o.completed_at = d.completed_at AND o.task_id = d.task_id
            RETURNING o.task_id, o.created_at
            """;
        String deleteBodiesSql = """
            DELETE FROM varde.task_body b
            USING unnest(?, ?) AS u(id, created_at)
            WHERE b.created_at = u.created_at AND b.id = u.id
            """;

        for (ShortRetentionTopic topic : topics) {
            Instant cutoff = now.minus(java.time.Duration.ofDays(topic.retentionDays()));
            List<Long> ids = new ArrayList<>();
            List<Timestamp> createdAts = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(deleteOutcomesSql)) {
                ps.setShort(1, topic.id());
                ps.setTimestamp(2, Timestamp.from(cutoff));
                ps.setInt(3, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        ids.add(rs.getLong(1));
                        createdAts.add(rs.getTimestamp(2));
                    }
                }
            }
            if (!ids.isEmpty()) {
                try (PreparedStatement ps = conn.prepareStatement(deleteBodiesSql)) {
                    ps.setArray(1, conn.createArrayOf("bigint", ids.toArray(Long[]::new)));
                    ps.setArray(2, conn.createArrayOf("timestamptz", createdAts.toArray(Timestamp[]::new)));
                    ps.executeUpdate();
                }
                total += ids.size();
            }
        }
        return total;
    }

    private record ShortRetentionTopic(short id, int retentionDays) {}
}
