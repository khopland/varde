package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import org.jspecify.annotations.Nullable;

/**
 * Claims ready tasks for a live worker node in either {@code FIFO} or 64-way sharded {@code SINGULAR} mode.
 *
 * <p>Every state transition is plain Java + standard SQL (zero PL/pgSQL functions):
 * <ul>
 *   <li>{@code FIFO}: 1 RTT total — verifies node liveness + topic unpaused/ordering, drains cancel-requested
 *       ready rows, locks &amp; activates up to {@code limit} tasks via {@code FOR UPDATE SKIP LOCKED}, and joins
 *       {@code varde.task_body} in a single CTE.</li>
 *   <li>{@code SINGULAR}: 2 RTTs in the common case while preserving the {@code READ COMMITTED} snapshot invariant
 *       from {@code model/Shards.tla}:
 *       <ol>
 *         <li>Statement 1 verifies node liveness + topic state, probes ready shards via O(1) per-shard lookups on
 *             {@code run_queue_shard_ready_idx} in wrap-around order from {@code startShard}, and acquires transaction
 *             advisory locks ({@code pg_try_advisory_xact_lock(1001, (topicId << 8) | shard)}) on a bounded set of
 *             ready shards.</li>
 *         <li>Statement 2 executes in a fresh {@code READ COMMITTED} snapshot (observing every claim committed by
 *             previous holders of the locked shards), selects eligible heads per identifier across all locked shards,
 *             drains leading cancel-requested heads so the next task for that key can run, locks &amp; activates heads
 *             with {@code FOR UPDATE SKIP LOCKED}, and joins {@code varde.task_body} in one shot.</li>
 *       </ol>
 *   </li>
 * </ul>
 */
final class TaskClaimer {

    /**
     * Single-RTT FIFO claim with fused node-liveness and topic-mode checks.
     * If the topic is not {@code FIFO} and is claimable, performs no FIFO mutations and emits a single
     * sentinel row ({@code task_id IS NULL}) carrying {@code block_lane_on_dead_letter}, {@code tx_now},
     * and the actual {@code ordering} code.
     */
    static final String SQL_CLAIM_FIFO_WITH_CONTEXT = Sql.load("claim/claim_fifo_with_context").formatted(BatchSql.track("cancelled", BatchSql.CANCELLED));

    /** Fallback FIFO claim body used when another hint observes an ordering switch to FIFO. */
    static final String SQL_CLAIM_FIFO_BODY = Sql.load("claim/claim_fifo_body").formatted(BatchSql.track("cancelled", BatchSql.CANCELLED));

    /** Single-RTT LIFO claim ({@code priority DESC, task_id DESC}) with fused node-liveness and topic-mode checks. */
    static final String SQL_CLAIM_LIFO_WITH_CONTEXT = Sql.load("claim/claim_lifo_with_context").formatted(BatchSql.track("cancelled", BatchSql.CANCELLED));

    /** Fallback LIFO claim body used when another hint observes an ordering switch to LIFO. */
    static final String SQL_CLAIM_LIFO_BODY = Sql.load("claim/claim_lifo_body").formatted(BatchSql.track("cancelled", BatchSql.CANCELLED));

    /**
     * Statement 1 for SINGULAR claim: verifies node liveness + topic state, finds ready shards in
     * wrap-around order from {@code startShard}, and acquires transaction advisory locks on up to
     * {@code shardBudget} shards.
     *
     * <p>{@code CASE WHEN EXISTS (...) THEN pg_try_advisory_xact_lock(...) ELSE false END} guarantees
     * short-circuit evaluation so empty shards are never locked; {@code generate_series(0, -1)} guarantees
     * zero probes and zero locks when the node is dead, topic is paused, or ordering switched to FIFO/LIFO.
     */
    static final String SQL_LOCK_SHARDS_WITH_CONTEXT = Sql.load("claim/lock_shards_with_context");

    /** Acquires transaction advisory locks on up to {@code shardBudget} ready shards starting at {@code fromOffset}. */
    static final String SQL_LOCK_SHARDS_RANGE = Sql.load("claim/lock_shards_range");

    static final String SQL_CLAIM_SINGULAR_BATCH_NO_DL = singularBatchSql(false);
    static final String SQL_CLAIM_SINGULAR_BATCH_WITH_DL = singularBatchSql(true);

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned CLAIM_FIFO_WITH_CONTEXT = HotPlan.pin(SQL_CLAIM_FIFO_WITH_CONTEXT);
    private static final HotPlan.Pinned CLAIM_FIFO_BODY = HotPlan.pin(SQL_CLAIM_FIFO_BODY);
    private static final HotPlan.Pinned CLAIM_LIFO_WITH_CONTEXT = HotPlan.pin(SQL_CLAIM_LIFO_WITH_CONTEXT);
    private static final HotPlan.Pinned CLAIM_LIFO_BODY = HotPlan.pin(SQL_CLAIM_LIFO_BODY);
    private static final HotPlan.Pinned LOCK_SHARDS_WITH_CONTEXT = HotPlan.pin(SQL_LOCK_SHARDS_WITH_CONTEXT);
    private static final HotPlan.Pinned LOCK_SHARDS_RANGE = HotPlan.pin(SQL_LOCK_SHARDS_RANGE);
    private static final HotPlan.Pinned CLAIM_SINGULAR_BATCH_NO_DL = HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_NO_DL);
    private static final HotPlan.Pinned CLAIM_SINGULAR_BATCH_WITH_DL = HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_WITH_DL);

    private static String singularBatchSql(boolean blockDeadLetter) {
        String dlFilter = blockDeadLetter
            ? """
                  AND NOT EXISTS (
                      SELECT 1 FROM varde.dead_letter d
                      WHERE d.topic_id = ? AND d.identifier = q.identifier
                  )
            """
            : "";
        return """
            WITH active_idents AS MATERIALIZED (
                SELECT a.identifier
                FROM varde.run_queue a
                WHERE a.topic_id = ?
                  AND a.lane_shard = ANY(?::smallint[])
                  AND a.state = 1
                  AND a.lane_shard IS NOT NULL
            ),
            has_waiting AS (
                SELECT EXISTS (
                    SELECT 1 FROM varde.run_queue r
                    WHERE r.topic_id = ?
                      AND r.state = 2
                      AND r.claims > 0
                      AND r.lane_shard IS NOT NULL
                ) AS any_waiting
            ),
            shard_candidates AS (
                SELECT ls.ord, q.task_id, q.created_at, q.identifier, q.priority, q.cancel_requested_at
                FROM unnest(?::smallint[]) WITH ORDINALITY AS ls(shard, ord)
                CROSS JOIN LATERAL (
                    SELECT q.task_id, q.created_at, q.identifier, q.priority, q.cancel_requested_at
                    FROM varde.run_queue q
                    WHERE q.topic_id = ?
                      AND q.lane_shard = ls.shard
                      AND q.state = 0
                      AND q.lane_shard IS NOT NULL
                      AND NOT EXISTS (SELECT 1 FROM active_idents a WHERE a.identifier = q.identifier)
                      AND (
                          NOT (SELECT any_waiting FROM has_waiting)
                          OR NOT EXISTS (
                              SELECT 1 FROM varde.run_queue r
                              WHERE r.topic_id = ?
                                AND r.identifier = q.identifier
                                AND r.state = 2
                                AND r.claims > 0
                                AND r.lane_shard IS NOT NULL
                                AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
                          )
                      )
            """ + dlFilter + """
                    ORDER BY q.priority DESC, q.task_id ASC
                    LIMIT ?
                ) q
            ),
            ranked AS (
                SELECT
                    sc.ord,
                    sc.task_id,
                    sc.identifier,
                    sc.priority,
                    (sc.cancel_requested_at IS NOT NULL) AS snap_cancel,
                    COUNT(*) FILTER (WHERE sc.cancel_requested_at IS NULL)
                        OVER (PARTITION BY sc.identifier ORDER BY sc.ord ASC, sc.priority DESC, sc.task_id ASC
                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS non_cancel_seen
                FROM shard_candidates sc
            ),
            heads_and_cancels AS MATERIALIZED (
                SELECT r.ord, r.task_id, r.identifier, r.priority, r.snap_cancel
                FROM ranked r
                WHERE (r.snap_cancel AND r.non_cancel_seen = 0)
                   OR (NOT r.snap_cancel AND r.non_cancel_seen = 1)
            ),
            locked AS MATERIALIZED (
                SELECT hc.ord, hc.priority, q.ctid AS tid, q.task_id, q.created_at, q.topic_id, q.identifier,
                       q.claims, q.failures, (q.cancel_requested_at IS NOT NULL) AS cancel_req
                FROM heads_and_cancels hc
                JOIN varde.run_queue q ON q.task_id = hc.task_id
                WHERE q.state = 0
                  AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = ? AND t.paused_at IS NULL)
                ORDER BY hc.ord ASC, hc.priority DESC, q.task_id ASC
                FOR UPDATE OF q SKIP LOCKED
            ),
            valid_locked AS MATERIALIZED (
                SELECT l.tid, l.task_id, l.created_at, l.topic_id, l.identifier, l.claims, l.failures, l.cancel_req,
                       COALESCE(
                           COUNT(*) FILTER (WHERE NOT l.cancel_req)
                               OVER (ORDER BY l.ord ASC, l.priority DESC, l.task_id ASC
                                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
                           0
                       ) AS heads_before
                FROM locked l
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM heads_and_cancels hc
                    WHERE hc.identifier = l.identifier
                      AND hc.snap_cancel
                      AND (hc.ord < l.ord
                           OR (hc.ord = l.ord AND (hc.priority > l.priority
                               OR (hc.priority = l.priority AND hc.task_id < l.task_id))))
                      AND NOT EXISTS (SELECT 1 FROM locked l2 WHERE l2.task_id = hc.task_id)
                )
            ),
            del_cancelled AS (
                DELETE FROM varde.run_queue q
                WHERE q.ctid = ANY (ARRAY(
                    SELECT vl.tid FROM valid_locked vl WHERE vl.cancel_req AND vl.heads_before < ?
                ))
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
            ),
            ins_cancelled AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                )
                SELECT c.task_id, c.created_at, ?, c.topic_id, c.identifier, 2, c.claims, c.failures
                FROM del_cancelled c
            ),
            """ + BatchSql.track("del_cancelled", BatchSql.CANCELLED) + """
            ,
            claimed AS (
                UPDATE varde.run_queue q
                SET state            = 1,
                    node_id          = ?,
                    claims           = q.claims + 1,
                    progress         = NULL,
                    progress_message = NULL,
                    progress_at      = NULL
                WHERE q.ctid = ANY (ARRAY(
                    SELECT vl.tid FROM valid_locked vl WHERE NOT vl.cancel_req AND vl.heads_before < ?
                ))
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures
            )
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id
            FROM claimed c
            JOIN varde.task_body b ON b.created_at = c.created_at AND b.id = c.task_id
            """;
    }

    private final DbClock clock;
    /**
     * Non-authoritative dispatch hint ({@code topicId -> 0 (FIFO) | 1 (SINGULAR)}).
     * Every SQL statement verifies {@code varde.topic.ordering} inside the transaction, so a stale
     * or cross-database hint never affects correctness and self-heals on the first mismatched call.
     */
    private final ConcurrentHashMap<Short, Short> orderingHint = new ConcurrentHashMap<>();

    TaskClaimer(DbClock clock) {
        this.clock = clock;
    }

    short orderingHint(short topicId) {
        return orderingHint.getOrDefault(topicId, (short) 0);
    }

    void recordOrderingHint(short topicId, short ordering) {
        orderingHint.put(topicId, ordering);
    }

    static int shardBudget(int remaining) {
        return Math.min(64, Math.max(2, remaining));
    }

    static int topicLockBase(short topicId) {
        return (topicId & 0xFFFF) << 8;
    }

    List<ClaimedRow> claim(Connection conn, short topicId, long nodeId, int limit, int startShard)
            throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();
        short hint = orderingHint(topicId);
        if (hint == 1) {
            return claimSingularWithContext(conn, topicId, nodeId, limit, startShard, offsetMicros);
        }
        return claimUnshardedWithContext(conn, topicId, nodeId, limit, startShard, offsetMicros, hint == 2);
    }

    /** True when the (non-authoritative) ordering hint says the topic is FIFO or LIFO, i.e. a claim is one statement. */
    boolean isFifoHint(short topicId) {
        return orderingHint(topicId) != 1;
    }

    /**
     * Single-statement FIFO/LIFO claim, safe to run with {@code autoCommit = true}: the whole claim
     * (liveness and topic checks, cancel drain, lock and activate) is one atomic statement.
     *
     * @return the claimed rows, or {@code null} when the topic's actual ordering did not match the hint;
     *     the statement then made no changes, the ordering hint is updated, and the caller must claim again
     */
    @Nullable List<ClaimedRow> claimFifoSingleStatement(Connection conn, short topicId, long nodeId, int limit)
            throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        boolean lifo = orderingHint(topicId) == 2;
        UnshardedClaim res = runUnshardedWithContext(conn, topicId, nodeId, limit, clock.offsetMicros(), lifo);
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null) {
            recordOrderingHint(topicId, redirectOrdering);
            return null;
        }
        return res.rows();
    }

    private List<ClaimedRow> claimUnshardedWithContext(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        int startShard,
        long offsetMicros,
        boolean lifo
    ) throws SQLException {
        UnshardedClaim res = runUnshardedWithContext(conn, topicId, nodeId, limit, offsetMicros, lifo);
        Instant redirectTxNow = res.redirectTxNow();
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null && redirectTxNow != null) {
            recordOrderingHint(topicId, redirectOrdering);
            if (redirectOrdering == 1) {
                return claimSingular(conn, topicId, res.redirectBlockDl(), nodeId, limit, startShard, redirectTxNow);
            }
            return redirectOrdering == 2
                ? claimLifoBody(conn, topicId, nodeId, limit, redirectTxNow)
                : claimFifoBody(conn, topicId, nodeId, limit, redirectTxNow);
        }
        return res.rows();
    }

    private static UnshardedClaim runUnshardedWithContext(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        long offsetMicros,
        boolean lifo
    ) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
        boolean redirectBlockDl = false;
        Instant redirectTxNow = null;
        Short redirectOrdering = null;

        try (PreparedStatement ps = HotPlan.prepare(conn, lifo ? CLAIM_LIFO_WITH_CONTEXT : CLAIM_FIFO_WITH_CONTEXT)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setShort(5, topicId);
            ps.setInt(6, limit);
            ps.setShort(7, topicId);
            ps.setInt(8, limit);
            ps.setLong(9, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        redirectBlockDl = rs.getBoolean(12);
                        redirectTxNow = rs.getTimestamp(13).toInstant();
                        redirectOrdering = rs.getShort(14);
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }
        rows.sort(lifo
            ? Comparator.comparingLong(ClaimedRow::taskId).reversed()
            : Comparator.comparingLong(ClaimedRow::taskId));
        return new UnshardedClaim(rows, redirectBlockDl, redirectTxNow, redirectOrdering);
    }

    private record UnshardedClaim(
        List<ClaimedRow> rows,
        boolean redirectBlockDl,
        @Nullable Instant redirectTxNow,
        @Nullable Short redirectOrdering
    ) {}

    List<ClaimedRow> claimFifoBody(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        Instant now
    ) throws SQLException {
        return runUnshardedBody(conn, CLAIM_FIFO_BODY, topicId, nodeId, limit, now);
    }

    List<ClaimedRow> claimLifoBody(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        Instant now
    ) throws SQLException {
        return runUnshardedBody(conn, CLAIM_LIFO_BODY, topicId, nodeId, limit, now);
    }

    private static List<ClaimedRow> runUnshardedBody(
        Connection conn,
        HotPlan.Pinned sql,
        short topicId,
        long nodeId,
        int limit,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setShort(4, topicId);
            ps.setShort(5, topicId);
            ps.setInt(6, limit);
            ps.setLong(7, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                return PostgresProtocol.readClaimedRows(rs);
            }
        }
    }

    private List<ClaimedRow> claimSingularWithContext(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        int start = startShard & 63;
        int budget = shardBudget(limit);

        short ordering;
        boolean blockDeadLetter;
        boolean canClaim;
        Instant txNow;
        Short[] lockedShards;
        int lastOff;

        try (PreparedStatement ps = HotPlan.prepare(conn, LOCK_SHARDS_WITH_CONTEXT)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setInt(5, start);
            ps.setShort(6, topicId);
            ps.setInt(7, topicLockBase(topicId));
            ps.setInt(8, budget);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                if (!rs.next()) {
                    return List.of();
                }
                ordering = rs.getShort(1);
                blockDeadLetter = rs.getBoolean(2);
                canClaim = rs.getBoolean(3);
                txNow = rs.getTimestamp(4).toInstant();
                lockedShards = readShortArray(rs, 5);
                lastOff = rs.getInt(6);
            }
        }

        if (!canClaim) {
            return List.of();
        }
        if (ordering == 0) {
            recordOrderingHint(topicId, (short) 0);
            return claimFifoBody(conn, topicId, nodeId, limit, txNow);
        }
        if (ordering == 2) {
            recordOrderingHint(topicId, (short) 2);
            return claimLifoBody(conn, topicId, nodeId, limit, txNow);
        }
        return claimSingularFromLockedShards(
            conn, topicId, blockDeadLetter, nodeId, limit, start, txNow, lockedShards, lastOff, budget
        );
    }

    List<ClaimedRow> claimSingular(
        Connection conn,
        short topicId,
        boolean blockDeadLetter,
        long nodeId,
        int limit,
        int startShard,
        Instant txNow
    ) throws SQLException {
        int start = startShard & 63;
        int budget = shardBudget(limit);
        ShardLockResult first = lockReadyShardsRange(conn, topicId, start, 0, budget);
        return claimSingularFromLockedShards(
            conn, topicId, blockDeadLetter, nodeId, limit, start, txNow, first.shards(), first.lastOff(), budget
        );
    }

    List<ClaimedRow> claimSingularFromLockedShards(
        Connection conn,
        short topicId,
        boolean blockDeadLetter,
        long nodeId,
        int limit,
        int start,
        Instant txNow,
        Short[] initialLockedShards,
        int initialLastOff,
        int initialBudget
    ) throws SQLException {
        if (initialLockedShards.length == 0) {
            return List.of();
        }

        Short[] lockedShards = initialLockedShards;
        int lastOff = initialLastOff;
        int budget = initialBudget;
        List<ClaimedRow> result = null;

        while (true) {
            int remaining = result == null ? limit : limit - result.size();
            List<ClaimedRow> batch = claimLockedShardsBatch(
                conn, topicId, blockDeadLetter, nodeId, remaining, txNow, lockedShards
            );
            if (!batch.isEmpty()) {
                if (result == null) {
                    if (batch.size() >= limit || lockedShards.length < budget || lastOff >= 63) {
                        batch.sort(Comparator.comparingLong(ClaimedRow::taskId));
                        return batch;
                    }
                    result = new ArrayList<>(batch);
                } else {
                    result.addAll(batch);
                }
            }

            int claimedSoFar = result == null ? 0 : result.size();
            if (claimedSoFar >= limit || lockedShards.length < budget || lastOff >= 63) {
                break;
            }

            int nextOffset = lastOff + 1;
            budget = batch.isEmpty() ? Math.min(64, Math.max(budget * 2, shardBudget(limit - claimedSoFar))) : shardBudget(limit - claimedSoFar);
            ShardLockResult next = lockReadyShardsRange(conn, topicId, start, nextOffset, budget);
            if (next.shards().length == 0) {
                break;
            }
            lockedShards = next.shards();
            lastOff = next.lastOff();
        }

        if (result == null || result.isEmpty()) {
            return List.of();
        }
        result.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return result;
    }

    private static ShardLockResult lockReadyShardsRange(
        Connection conn,
        short topicId,
        int start,
        int fromOffset,
        int budget
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, LOCK_SHARDS_RANGE)) {
            ps.setInt(1, fromOffset);
            ps.setInt(2, start);
            ps.setShort(3, topicId);
            ps.setInt(4, topicLockBase(topicId));
            ps.setInt(5, budget);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return new ShardLockResult(readShortArray(rs, 1), rs.getInt(2));
            }
        }
    }

    private static List<ClaimedRow> claimLockedShardsBatch(
        Connection conn,
        short topicId,
        boolean blockDeadLetter,
        long nodeId,
        int remaining,
        Instant txNow,
        Short[] lockedShards
    ) throws SQLException {
        HotPlan.Pinned sql = blockDeadLetter ? CLAIM_SINGULAR_BATCH_WITH_DL : CLAIM_SINGULAR_BATCH_NO_DL;
        int perShardLimit = Math.max(remaining, (remaining * 4 + lockedShards.length - 1) / lockedShards.length);
        try (PreparedStatement ps = HotPlan.prepare(conn, sql)) {
            Array shardsArray = conn.createArrayOf("smallint", lockedShards);
            int idx = 1;
            ps.setShort(idx++, topicId);
            ps.setArray(idx++, shardsArray);
            ps.setShort(idx++, topicId);
            ps.setArray(idx++, shardsArray);
            ps.setShort(idx++, topicId);
            ps.setShort(idx++, topicId);
            if (blockDeadLetter) {
                ps.setShort(idx++, topicId);
            }
            ps.setInt(idx++, perShardLimit);
            ps.setShort(idx++, topicId);
            ps.setInt(idx++, remaining);
            ps.setTimestamp(idx++, Timestamp.from(txNow));
            ps.setLong(idx++, nodeId);
            ps.setInt(idx, remaining);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                return PostgresProtocol.readClaimedRows(rs);
            }
        }
    }

    static Short[] readShortArray(ResultSet rs, int columnIndex) throws SQLException {
        Array arr = rs.getArray(columnIndex);
        if (arr == null) {
            return new Short[0];
        }
        try {
            Object raw = arr.getArray();
            if (raw instanceof Short[] shorts) {
                return shorts;
            }
            Object[] objs = (Object[]) raw;
            Short[] out = new Short[objs.length];
            for (int i = 0; i < objs.length; i++) {
                out[i] = ((Number) objs[i]).shortValue();
            }
            return out;
        } finally {
            arr.free();
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    private record ShardLockResult(Short[] shards, int lastOff) {}
}
