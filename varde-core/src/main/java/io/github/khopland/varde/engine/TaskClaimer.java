package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import org.jspecify.annotations.Nullable;

/**
 * Claims ready tasks for a live worker node in either {@code FIFO} or 64-way sharded {@code SINGULAR} mode.
 *
 * <p>Every state transition is plain Java + standard SQL (no PL/pgSQL functions):
 * <ul>
 *   <li>Preamble checks node liveness and loads topic mode in 1 RTT.</li>
 *   <li>{@code FIFO}: drains any cancel-requested ready rows and claims a batch in 1 combined CTE
 *       using {@code FOR UPDATE SKIP LOCKED}.</li>
 *   <li>{@code SINGULAR}: finds shards with ready work in 1 query, acquires each shard's transaction
 *       advisory lock ({@code pg_try_advisory_xact_lock(1001, (topicId << 8) | shard)}), reads eligible
 *       head candidates in a fresh {@code READ COMMITTED} snapshot, and locks + activates each head in 1 RTT.</li>
 * </ul>
 */
final class TaskClaimer {

    private final DbClock clock;

    TaskClaimer(DbClock clock) {
        this.clock = clock;
    }

    List<ClaimedRow> claim(Connection conn, short topicId, long nodeId, int limit, int startShard)
            throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();

        // Single RTT: verify node liveness, load topic ordering/pause state, and get txNow
        ClaimContext ctx = loadClaimContext(conn, topicId, nodeId, offsetMicros);
        if (ctx == null || !ctx.nodeAlive() || ctx.paused()) {
            return List.of();
        }

        if (ctx.ordering() == 0) {
            return claimFifo(conn, topicId, nodeId, limit, ctx.txNow());
        }
        return claimSingular(conn, topicId, ctx.blockLaneOnDeadLetter(), nodeId, limit, startShard, ctx.txNow());
    }

    private static @Nullable ClaimContext loadClaimContext(
        Connection conn,
        short topicId,
        long nodeId,
        long offsetMicros
    ) throws SQLException {
        String sql = """
            SELECT
                EXISTS(
                    SELECT 1 FROM varde.node n
                    WHERE n.id = ?
                      AND n.stopped_at IS NULL
                      AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
                ) AS node_alive,
                t.ordering,
                t.block_lane_on_dead_letter,
                (t.paused_at IS NOT NULL) AS paused,
                (now() + (?::bigint * interval '1 microsecond')) AS tx_now
            FROM varde.topic t
            WHERE t.id = ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, nodeId);
            ps.setLong(2, offsetMicros);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new ClaimContext(
                    rs.getBoolean(1),
                    rs.getShort(2),
                    rs.getBoolean(3),
                    rs.getBoolean(4),
                    rs.getTimestamp(5).toInstant()
                );
            }
        }
    }

    /** Single RTT FIFO claim: drains cancel-requested ready rows and claims up to {@code limit} ready tasks. */
    private static List<ClaimedRow> claimFifo(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        Instant now
    ) throws SQLException {
        String sql = """
            WITH cancelled AS (
                DELETE FROM varde.run_queue q
                WHERE q.task_id IN (
                    SELECT q2.task_id
                    FROM varde.run_queue q2
                    WHERE q2.topic_id = ?
                      AND q2.state = 0
                      AND q2.cancel_requested_at IS NOT NULL
                    ORDER BY q2.priority DESC, q2.task_id ASC
                    LIMIT ?
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
            ),
            ins_cancelled AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                )
                SELECT c.task_id, c.created_at, ?, c.topic_id, c.identifier, 2, c.claims, c.failures
                FROM cancelled c
            ),
            picked AS (
                SELECT q.task_id
                FROM varde.run_queue q
                WHERE q.topic_id = ?
                  AND q.state = 0
                  AND q.lane_shard IS NULL
                  AND q.cancel_requested_at IS NULL
                  AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = ? AND t.paused_at IS NULL)
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            ),
            claimed AS (
                UPDATE varde.run_queue q
                SET state            = 1,
                    node_id          = ?,
                    claims           = q.claims + 1,
                    progress         = NULL,
                    progress_message = NULL,
                    progress_at      = NULL
                FROM picked p
                WHERE q.task_id = p.task_id
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures
            )
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id
            FROM claimed c
            JOIN varde.task_body b ON b.created_at = c.created_at AND b.id = c.task_id
            ORDER BY c.task_id ASC
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setShort(4, topicId);
            ps.setShort(5, topicId);
            ps.setInt(6, limit);
            ps.setLong(7, nodeId);
            return PostgresProtocol.readClaimedRows(ps);
        }
    }

    private static List<ClaimedRow> claimSingular(
        Connection conn,
        short topicId,
        boolean blockDeadLetter,
        long nodeId,
        int limit,
        int startShard,
        Instant now
    ) throws SQLException {
        // Single query to discover which shards have ready work, avoiding up to 64 empty probes over JDBC
        List<Short> readyShards = findReadyShards(conn, topicId, startShard);
        if (readyShards.isEmpty()) {
            return List.of();
        }

        List<Long> pickedIds = new ArrayList<>(limit);
        Set<String> seenIdentifiers = new HashSet<>();

        for (short shard : readyShards) {
            if (pickedIds.size() >= limit) {
                break;
            }
            if (!tryLockShard(conn, topicId, shard)) {
                continue;
            }

            // Fresh READ COMMITTED statement after acquiring the shard lock: observes every claim
            // committed by the previous holder of this shard lock.
            int remaining = limit - pickedIds.size();
            List<SingularCandidate> candidates = findSingularCandidates(conn, topicId, shard, blockDeadLetter, remaining * 4);
            for (SingularCandidate cand : candidates) {
                if (pickedIds.size() >= limit) {
                    break;
                }
                // First candidate seen for a key is its head; no later task for that key may run in this claim.
                if (!seenIdentifiers.add(cand.identifier())) {
                    continue;
                }

                // 1 RTT: lock head with FOR UPDATE SKIP LOCKED and activate immediately unless cancel was requested
                LockedHead head = lockAndActivateHead(conn, topicId, cand.taskId(), nodeId);
                if (head == null) {
                    continue;
                }

                if (head.cancelRequested()) {
                    recordCancelledOnClaim(conn, topicId, cand, head, now);
                    // Head is gone, so the key's next task may run in this same claim.
                    seenIdentifiers.remove(cand.identifier());
                    continue;
                }

                pickedIds.add(cand.taskId());
            }
        }

        if (pickedIds.isEmpty()) {
            return List.of();
        }
        return loadClaimedRows(conn, pickedIds);
    }

    private static List<Short> findReadyShards(Connection conn, short topicId, int startShard) throws SQLException {
        int start = startShard & 63;
        String sql = """
            SELECT DISTINCT q.lane_shard
            FROM varde.run_queue q
            WHERE q.topic_id = ? AND q.state = 0 AND q.lane_shard IS NOT NULL
            """;
        List<Short> shards = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    shards.add(rs.getShort(1));
                }
            }
        }
        shards.sort((a, b) -> Integer.compare((a - start + 64) & 63, (b - start + 64) & 63));
        return shards;
    }

    private static boolean tryLockShard(Connection conn, short topicId, short shard) throws SQLException {
        int lockKey = ((topicId & 0xFFFF) << 8) | (shard & 0xFF);
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1001, ?)")) {
            ps.setInt(1, lockKey);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    /**
     * Eligible SINGULAR candidates for one shard in claim order ({@code priority DESC, task_id ASC}).
     * A row qualifies only if its key has no active task, no earlier claimed/waiting task, and
     * (when {@code blockDeadLetter} is set) no dead letter.
     */
    static List<SingularCandidate> findSingularCandidates(
        Connection conn,
        short topicId,
        short shard,
        boolean blockDeadLetter,
        int limit
    ) throws SQLException {
        String sql = """
            SELECT q.task_id, q.created_at, q.identifier
            FROM varde.run_queue q
            WHERE q.topic_id = ?
              AND q.lane_shard = ?
              AND q.state = 0
              AND NOT EXISTS (
                  SELECT 1 FROM varde.run_queue a
                  WHERE a.topic_id = ? AND a.identifier = q.identifier AND a.state = 1 AND a.lane_shard IS NOT NULL
              )
              AND NOT EXISTS (
                  SELECT 1 FROM varde.run_queue r
                  WHERE r.topic_id = ?
                    AND r.identifier = q.identifier
                    AND r.state = 2
                    AND r.claims > 0
                    AND r.lane_shard IS NOT NULL
                    AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
              )
              AND (
                  NOT ?
                  OR NOT EXISTS (
                      SELECT 1 FROM varde.dead_letter d
                      WHERE d.topic_id = ? AND d.identifier = q.identifier
                  )
              )
            ORDER BY q.priority DESC, q.task_id ASC
            LIMIT ?
            """;
        List<SingularCandidate> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setShort(2, shard);
            ps.setShort(3, topicId);
            ps.setShort(4, topicId);
            ps.setBoolean(5, blockDeadLetter);
            ps.setShort(6, topicId);
            ps.setInt(7, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new SingularCandidate(rs.getLong(1), rs.getTimestamp(2).toInstant(), rs.getString(3)));
                }
            }
        }
        return out;
    }

    /** Locks the head row with {@code FOR UPDATE SKIP LOCKED} and activates it in 1 RTT unless cancel was requested. */
    private static @Nullable LockedHead lockAndActivateHead(Connection conn, short topicId, long taskId, long nodeId)
            throws SQLException {
        String sql = """
            WITH head AS (
                SELECT task_id, created_at, claims, failures, (cancel_requested_at IS NOT NULL) AS cancel_req
                FROM varde.run_queue
                WHERE task_id = ?
                  AND state = 0
                  AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = ? AND t.paused_at IS NULL)
                FOR UPDATE SKIP LOCKED
            ),
            upd AS (
                UPDATE varde.run_queue q
                SET state            = 1,
                    node_id          = ?,
                    claims           = q.claims + 1,
                    progress         = NULL,
                    progress_message = NULL,
                    progress_at      = NULL
                FROM head h
                WHERE q.task_id = h.task_id AND NOT h.cancel_req
                RETURNING q.task_id
            )
            SELECT h.created_at, h.claims, h.failures, h.cancel_req
            FROM head h
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            ps.setShort(2, topicId);
            ps.setLong(3, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new LockedHead(rs.getTimestamp(1).toInstant(), rs.getInt(2), rs.getInt(3), rs.getBoolean(4));
            }
        }
    }

    private static void recordCancelledOnClaim(
        Connection conn,
        short topicId,
        SingularCandidate cand,
        LockedHead head,
        Instant now
    ) throws SQLException {
        String sql = """
            WITH del AS (
                DELETE FROM varde.run_queue WHERE task_id = ?
            )
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
            ) VALUES (?, ?, ?, ?, ?, 2, ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, cand.taskId());
            ps.setLong(2, cand.taskId());
            ps.setTimestamp(3, Timestamp.from(head.createdAt()));
            ps.setTimestamp(4, Timestamp.from(now));
            ps.setShort(5, topicId);
            ps.setString(6, cand.identifier());
            ps.setInt(7, head.claims());
            ps.setInt(8, head.failures());
            ps.executeUpdate();
        }
    }

    private static List<ClaimedRow> loadClaimedRows(Connection conn, List<Long> pickedIds) throws SQLException {
        String sql = """
            SELECT q.task_id, q.created_at, q.identifier, q.claims, q.failures,
                   b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id
            FROM varde.run_queue q
            JOIN varde.task_body b ON b.created_at = q.created_at AND b.id = q.task_id
            WHERE q.task_id = ANY(?)
            ORDER BY q.task_id ASC
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", pickedIds.toArray(Long[]::new)));
            return PostgresProtocol.readClaimedRows(ps);
        }
    }

    private record ClaimContext(
        boolean nodeAlive,
        short ordering,
        boolean blockLaneOnDeadLetter,
        boolean paused,
        Instant txNow
    ) {}

    record SingularCandidate(long taskId, Instant createdAt, String identifier) {}

    private record LockedHead(Instant createdAt, int claims, int failures, boolean cancelRequested) {}
}
