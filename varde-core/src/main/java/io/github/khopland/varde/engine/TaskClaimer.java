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
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import org.jspecify.annotations.Nullable;

/**
 * Claims ready tasks for a live worker node in either {@code FIFO} or 64-way sharded {@code SINGULAR} mode.
 *
 * <p>Every state transition is plain Java + standard SQL (zero PL/pgSQL functions):
 * <ul>
 *   <li>{@code FIFO}: 1 auto-commit RTT — verifies node liveness + topic unpaused/ordering, drains cancel-requested
 *       ready rows when needed, locks &amp; activates up to {@code limit} tasks via {@code FOR UPDATE SKIP LOCKED},
 *       and returns inline payload/headers in a single CTE.</li>
 *   <li>{@code SINGULAR}: 1 auto-commit RTT in the common case via leased shards in {@code varde.singular_shard},
 *       falling back to shard lease acquisition/stealing on cold start or expiry, while preserving single-key
 *       exclusivity under {@code READ COMMITTED}.</li>
 * </ul>
 */
final class TaskClaimer {

    /**
     * Single-RTT FIFO claim with fused node-liveness and topic-mode checks (full path: drains
     * cancel-requested rows and tracks batch cancellations).
     */
    static final String SQL_CLAIM_FIFO_WITH_CONTEXT = Sql.load("claim/claim_fifo_with_context").formatted(BatchSql.track("cancelled", BatchSql.CANCELLED));

    /**
     * Lean single-RTT FIFO claim: omits {@code task_outcome} and {@code batch} CTEs when no
     * cancel-requested ready rows exist on the topic. Falls back to {@link #SQL_CLAIM_FIFO_WITH_CONTEXT}
     * if cancel drain is needed.
     */
    static final String SQL_CLAIM_FIFO_WITH_CONTEXT_LEAN = Sql.load("claim/claim_fifo_with_context_lean");

    /** Fallback FIFO claim body used when another hint observes an ordering switch to FIFO. */
    static final String SQL_CLAIM_FIFO_BODY = Sql.load("claim/claim_fifo_body").formatted(BatchSql.track("cancelled", BatchSql.CANCELLED));

    /**
     * Statement 1 for explicit-tx SINGULAR claim: verifies node liveness + topic state, finds ready
     * shards in wrap-around order from {@code startShard}, and locks up to {@code shardBudget} rows
     * in {@code varde.singular_shard} with {@code FOR UPDATE SKIP LOCKED}.
     */
    static final String SQL_LOCK_SHARDS_WITH_CONTEXT = Sql.load("claim/lock_shards_with_context");

    /** Locks up to {@code shardBudget} ready shards in {@code varde.singular_shard} starting at {@code fromOffset}. */
    static final String SQL_LOCK_SHARDS_RANGE = Sql.load("claim/lock_shards_range");

    /** Leases/renews (and optionally steals ready) SINGULAR shards in {@code varde.singular_shard}. */
    static final String SQL_ACQUIRE_SINGULAR_SHARDS = Sql.load("claim/acquire_singular_shards");

    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN_NO_DL = singularOwnedClaimSql(false);
    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN_WITH_DL = singularOwnedClaimSql(true);

    static final String SQL_CLAIM_SINGULAR_BATCH_NO_DL = singularBatchSql(false);
    static final String SQL_CLAIM_SINGULAR_BATCH_WITH_DL = singularBatchSql(true);

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned CLAIM_FIFO_WITH_CONTEXT = HotPlan.pin(SQL_CLAIM_FIFO_WITH_CONTEXT);
    private static final HotPlan.Pinned CLAIM_FIFO_WITH_CONTEXT_LEAN = HotPlan.pin(SQL_CLAIM_FIFO_WITH_CONTEXT_LEAN);
    private static final HotPlan.Pinned CLAIM_FIFO_BODY = HotPlan.pin(SQL_CLAIM_FIFO_BODY);
    private static final HotPlan.Pinned LOCK_SHARDS_WITH_CONTEXT = HotPlan.pin(SQL_LOCK_SHARDS_WITH_CONTEXT);
    private static final HotPlan.Pinned LOCK_SHARDS_RANGE = HotPlan.pin(SQL_LOCK_SHARDS_RANGE);
    private static final HotPlan.Pinned ACQUIRE_SINGULAR_SHARDS = HotPlan.pin(SQL_ACQUIRE_SINGULAR_SHARDS);
    private static final HotPlan.Pinned CLAIM_SINGULAR_OWNED_LEAN_NO_DL = HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN_NO_DL);
    private static final HotPlan.Pinned CLAIM_SINGULAR_OWNED_LEAN_WITH_DL = HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN_WITH_DL);
    private static final HotPlan.Pinned CLAIM_SINGULAR_BATCH_NO_DL = HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_NO_DL);
    private static final HotPlan.Pinned CLAIM_SINGULAR_BATCH_WITH_DL = HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_WITH_DL);

    static final int SHARD_LEASE_SECONDS = 15;
    private static final long SHARD_RENEW_INTERVAL_NANOS = 5_000_000_000L;

    static String singularOwnedClaimSql(boolean blockDeadLetter) {
        String dlFilter = blockDeadLetter
            ? """
                      AND NOT EXISTS (
                          SELECT 1 FROM varde.dead_letter d
                          WHERE d.topic_id = ? AND d.identifier = q.identifier
                      )
            """
            : "";
        return ("""
            WITH ts AS (
                SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
            ),
            ctx AS (
                SELECT
                    t.ordering,
                    t.block_lane_on_dead_letter,
                    (t.succeeded_retention_days > 0) AS record_succeeded,
                    (t.paused_at IS NULL AND EXISTS (
                        SELECT 1 FROM varde.node n
                        WHERE n.id = ?
                          AND n.stopped_at IS NULL
                          AND n.expires_at > (SELECT ts.wall_now FROM ts)
                    )) AS can_claim
                FROM varde.topic t
                WHERE t.id = ?
            ),
            owned AS MATERIALIZED (
                SELECT ss.lane_shard
                FROM unnest(?::smallint[]) AS u(shard)
                JOIN varde.singular_shard ss
                  ON ss.topic_id = ? AND ss.lane_shard = u.shard
                WHERE ss.node_id = ?
                  AND ss.lease_until > (SELECT ts.wall_now FROM ts)
                  AND COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.block_lane_on_dead_letter = %s FROM ctx c), false)
                ORDER BY ss.lane_shard ASC
                FOR SHARE OF ss
            ),
            active_idents AS MATERIALIZED (
                SELECT a.identifier
                FROM varde.run_queue a
                WHERE a.topic_id = ?
                  AND a.lane_shard = ANY (ARRAY(SELECT o.lane_shard FROM owned o))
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
            shard_candidates AS MATERIALIZED (
                SELECT sc.ctid AS tid, sc.task_id, sc.identifier, sc.priority, sc.cancel_requested_at
                FROM owned o
                CROSS JOIN LATERAL (
                    SELECT q.ctid, q.task_id, q.identifier, q.priority, q.cancel_requested_at
                    FROM varde.run_queue q
                    WHERE q.topic_id = ?
                      AND q.lane_shard = o.lane_shard
                      AND q.state = 0
                      AND q.lane_shard IS NOT NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM active_idents ai WHERE ai.identifier = q.identifier
                      )
                      AND (
                          NOT (SELECT hw.any_waiting FROM has_waiting hw)
                          OR NOT EXISTS (
                              SELECT 1 FROM varde.run_queue r
                              WHERE r.topic_id = ?
                                AND r.identifier = q.identifier
                                AND r.state = 2
                                AND r.claims > 0
                                AND r.lane_shard IS NOT NULL
                                AND (r.priority > q.priority
                                     OR (r.priority = q.priority AND r.task_id < q.task_id))
                          )
                      )
            """ + dlFilter + """
                    ORDER BY q.priority DESC, q.task_id ASC
                    LIMIT ?
                ) sc
            ),
            has_cancelled AS (
                SELECT EXISTS (
                    SELECT 1 FROM shard_candidates WHERE cancel_requested_at IS NOT NULL
                ) AS any_cancelled
            ),
            picked AS (
                SELECT q.ctid AS tid
                FROM (
                    SELECT DISTINCT ON (sc.identifier) sc.tid, sc.priority, sc.task_id
                    FROM shard_candidates sc
                    WHERE NOT (SELECT hc.any_cancelled FROM has_cancelled hc)
                    ORDER BY sc.identifier, sc.priority DESC, sc.task_id ASC
                ) heads
                JOIN varde.run_queue q ON q.ctid = heads.tid
                WHERE q.state = 0
                  AND q.cancel_requested_at IS NULL
                ORDER BY heads.priority DESC, heads.task_id ASC
                LIMIT ?
                FOR UPDATE OF q SKIP LOCKED
            ),
            claimed AS (
                UPDATE varde.run_queue q
                SET state            = 1,
                    node_id          = ?,
                    claims           = q.claims + 1,
                    progress         = NULL,
                    progress_message = NULL,
                    progress_at      = NULL
                WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
                          q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id,
                          (q.batch_id IS NOT NULL) AS in_batch
            )
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id, c.in_batch,
                   0::bigint AS owned_mask, false AS any_cancelled, false AS can_claim,
                   0::smallint AS actual_ordering, false AS actual_block_dl, false AS record_succeeded
            FROM claimed c
            UNION ALL
            SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
                   NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint, NULL::boolean,
                   COALESCE((SELECT bit_or(1::bigint << o.lane_shard) FROM owned o), 0::bigint),
                   (SELECT hc.any_cancelled FROM has_cancelled hc),
                   COALESCE((SELECT cx.can_claim FROM ctx cx), false),
                   COALESCE((SELECT cx.ordering FROM ctx cx), -1::smallint),
                   COALESCE((SELECT cx.block_lane_on_dead_letter FROM ctx cx), false),
                   COALESCE((SELECT cx.record_succeeded FROM ctx cx), false)
            """).formatted(blockDeadLetter ? "true" : "false");
    }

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
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id,
                          q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
            ),
            ins_cancelled AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
                    content_type, payload, headers, system_meta, parent_id, root_id
                )
                SELECT c.task_id, c.created_at, ?, c.topic_id, c.identifier, 2, c.claims, c.failures,
                       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id
                FROM del_cancelled c
                JOIN varde.topic t ON t.id = c.topic_id
                WHERE t.cancelled_retention_days > 0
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
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
                          q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id,
                          (q.batch_id IS NOT NULL) AS in_batch
            )
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id, c.in_batch
            FROM claimed c
            """;
    }

    private final DbClock clock;
    /**
     * Non-authoritative dispatch hint ({@code topicId -> 0 (FIFO) | 1 (SINGULAR)}).
     * Every SQL statement verifies {@code varde.topic.ordering} inside the transaction, so a stale
     * or cross-database hint never affects correctness and self-heals on the first mismatched call.
     */
    private final ConcurrentHashMap<Short, Short> orderingHint = new ConcurrentHashMap<>();
    /** Non-authoritative hint ({@code topicId -> true} when {@code succeeded_retention_days > 0}). */
    private final ConcurrentHashMap<Short, Boolean> recordSucceededHint = new ConcurrentHashMap<>();
    /** Non-authoritative hint ({@code topicId -> true} when {@code block_lane_on_dead_letter = true}). */
    private final ConcurrentHashMap<Short, Boolean> blockDeadLetterHint = new ConcurrentHashMap<>();
    /** Per-(topic, node) SINGULAR shard lease ownership + in-flight same-node serialization masks. */
    private final ConcurrentHashMap<ShardKey, ShardLeases> shardLeases = new ConcurrentHashMap<>();

    private record ShardKey(short topicId, long nodeId) {}

    /**
     * Tracks leased shards and currently in-flight shards for one {@code (topicId, nodeId)} pair.
     * {@code busyMask} guarantees at most one statement on this node operates on a given shard at a time,
     * while {@code varde.singular_shard} row locks ({@code FOR SHARE} vs {@code FOR UPDATE}) serialize
     * across nodes under {@code READ COMMITTED}.
     */
    static final class ShardLeases {
        final ReentrantLock renewLock = new ReentrantLock();
        private long ownedMask;
        private long busyMask;
        private long renewAtNanos;
        private long lastOffsetMicros;
        private int cursor;

        synchronized long snapshotOwned() {
            return ownedMask;
        }

        synchronized boolean needsRenew(long offsetMicros) {
            return ownedMask == 0L || offsetMicros != lastOffsetMicros || System.nanoTime() - renewAtNanos >= 0L;
        }

        synchronized void updateOwned(long newOwnedMask, long offsetMicros) {
            this.ownedMask = newOwnedMask;
            this.lastOffsetMicros = offsetMicros;
            this.renewAtNanos = System.nanoTime() + SHARD_RENEW_INTERVAL_NANOS;
        }

        synchronized long tryCheckoutShards(int maxCount) {
            long avail = ownedMask & ~busyMask;
            if (avail == 0L || maxCount <= 0) {
                return 0L;
            }
            long picked = 0L;
            int count = 0;
            int c = cursor;
            for (int step = 0; step < 64 && count < maxCount; step++) {
                int s = (c + step) & 63;
                long bit = 1L << s;
                if ((avail & bit) != 0L) {
                    picked |= bit;
                    count++;
                    cursor = (s + 1) & 63;
                }
            }
            busyMask |= picked;
            return picked;
        }

        synchronized long tryCheckoutAllFree(long excludeMask) {
            long avail = ownedMask & ~busyMask & ~excludeMask;
            if (avail == 0L) {
                return 0L;
            }
            busyMask |= avail;
            return avail;
        }

        synchronized void releaseShards(long checkedOutMask, long confirmedOwnedMask) {
            busyMask &= ~checkedOutMask;
            long lost = checkedOutMask & ~confirmedOwnedMask;
            if (lost != 0L) {
                ownedMask &= ~lost;
            }
        }
    }

    TaskClaimer(DbClock clock) {
        this.clock = clock;
    }

    ShardLeases leases(short topicId, long nodeId) {
        return shardLeases.computeIfAbsent(new ShardKey(topicId, nodeId), k -> new ShardLeases());
    }

    short orderingHint(short topicId) {
        return orderingHint.getOrDefault(topicId, (short) 0);
    }

    void recordOrderingHint(short topicId, short ordering) {
        orderingHint.put(topicId, ordering);
    }

    boolean recordSucceededHint(short topicId) {
        return recordSucceededHint.getOrDefault(topicId, Boolean.FALSE);
    }

    void recordSucceededHint(short topicId, boolean recordSucceeded) {
        recordSucceededHint.put(topicId, recordSucceeded);
    }

    boolean blockDeadLetterHint(short topicId) {
        return blockDeadLetterHint.getOrDefault(topicId, Boolean.FALSE);
    }

    void recordBlockDeadLetterHint(short topicId, boolean blockDeadLetter) {
        blockDeadLetterHint.put(topicId, blockDeadLetter);
    }

    static Short[] maskToShardArray(long mask) {
        int n = Long.bitCount(mask);
        Short[] arr = new Short[n];
        long m = mask;
        int i = 0;
        while (m != 0L) {
            int s = Long.numberOfTrailingZeros(m);
            arr[i++] = (short) s;
            m &= m - 1L;
        }
        return arr;
    }

    static int ownedPerShardLimit(int limit, int shardCount) {
        if (shardCount <= 1) {
            return Math.max(limit, limit * 4);
        }
        return Math.max(4, Math.min(limit, (limit * 2 + shardCount - 1) / shardCount));
    }

    static int shardBudget(int remaining) {
        return Math.min(64, Math.max(2, remaining));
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
        return claimFifoWithContext(conn, topicId, nodeId, limit, startShard, offsetMicros);
    }

    /** True when the (non-authoritative) ordering hint says the topic is FIFO, i.e. a claim is one statement. */
    boolean isFifoHint(short topicId) {
        return orderingHint(topicId) != 1;
    }

    /**
     * Single-statement FIFO claim, safe to run with {@code autoCommit = true}: the whole claim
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
        FifoClaim res = runFifoWithContext(conn, topicId, nodeId, limit, clock.offsetMicros());
        if (res.recordSucceeded() != null) {
            recordSucceededHint(topicId, res.recordSucceeded());
        }
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null) {
            recordOrderingHint(topicId, redirectOrdering);
            return null;
        }
        return res.rows();
    }

    private List<ClaimedRow> claimFifoWithContext(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        FifoClaim res = runFifoWithContext(conn, topicId, nodeId, limit, offsetMicros);
        if (res.recordSucceeded() != null) {
            recordSucceededHint(topicId, res.recordSucceeded());
        }
        Instant redirectTxNow = res.redirectTxNow();
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null && redirectTxNow != null) {
            recordOrderingHint(topicId, redirectOrdering);
            return claimSingular(conn, topicId, res.redirectBlockDl(), nodeId, limit, startShard, redirectTxNow);
        }
        return res.rows();
    }

    private static FifoClaim runFifoWithContext(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        long offsetMicros
    ) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
        boolean redirectBlockDl = false;
        Instant redirectTxNow = null;
        Short redirectOrdering = null;
        boolean needsCancelDrain = false;
        Boolean recordSucceeded = null;

        try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_FIFO_WITH_CONTEXT_LEAN)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setShort(5, topicId);
            ps.setInt(6, limit);
            ps.setLong(7, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        redirectBlockDl = rs.getBoolean(13);
                        redirectTxNow = rs.getTimestamp(14).toInstant();
                        short actualOrd = rs.getShort(15);
                        if (actualOrd != 0) {
                            redirectOrdering = actualOrd;
                        }
                        needsCancelDrain = rs.getBoolean(16);
                        recordSucceeded = rs.getBoolean(17);
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }
        if (redirectOrdering == null && needsCancelDrain) {
            return runFifoWithContextFull(conn, topicId, nodeId, limit, offsetMicros);
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return new FifoClaim(rows, redirectBlockDl, redirectTxNow, redirectOrdering, recordSucceeded);
    }

    private static FifoClaim runFifoWithContextFull(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        long offsetMicros
    ) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
        boolean redirectBlockDl = false;
        Instant redirectTxNow = null;
        Short redirectOrdering = null;
        Boolean recordSucceeded = null;

        try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_FIFO_WITH_CONTEXT)) {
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
                        redirectBlockDl = rs.getBoolean(13);
                        redirectTxNow = rs.getTimestamp(14).toInstant();
                        short actualOrd = rs.getShort(15);
                        if (actualOrd != 0) {
                            redirectOrdering = actualOrd;
                        }
                        recordSucceeded = rs.getBoolean(16);
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return new FifoClaim(rows, redirectBlockDl, redirectTxNow, redirectOrdering, recordSucceeded);
    }

    private record FifoClaim(
        List<ClaimedRow> rows,
        boolean redirectBlockDl,
        @Nullable Instant redirectTxNow,
        @Nullable Short redirectOrdering,
        @Nullable Boolean recordSucceeded
    ) {}

    List<ClaimedRow> claimFifoBody(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_FIFO_BODY)) {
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

    /**
     * Renews this node's leased shards and acquires unleased/expired shards (or steals ready shards
     * from other nodes when {@code steal} is true). Auto-seeds the 64 shard rows if missing.
     */
    long acquireSingularShards(Connection conn, short topicId, long nodeId, boolean steal, int startShard)
            throws SQLException {
        long offsetMicros = clock.offsetMicros();
        int start = startShard & 63;
        for (int attempt = 0; attempt < 2; attempt++) {
            long ownedMask;
            int totalShards;
            try (PreparedStatement ps = HotPlan.prepare(conn, ACQUIRE_SINGULAR_SHARDS)) {
                ps.setLong(1, offsetMicros);
                ps.setInt(2, SHARD_LEASE_SECONDS);
                ps.setShort(3, topicId);
                ps.setLong(4, nodeId);
                ps.setShort(5, topicId);
                ps.setBoolean(6, steal);
                ps.setLong(7, nodeId);
                ps.setInt(8, start);
                ps.setBoolean(9, steal);
                ps.setLong(10, nodeId);
                ps.setInt(11, SHARD_LEASE_SECONDS);
                ps.setShort(12, topicId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    rs.next();
                    ownedMask = rs.getLong(1);
                    totalShards = rs.getInt(2);
                }
            }
            if (totalShards < 64 && attempt == 0) {
                TopicStore.ensureSingularShards(conn, topicId);
                continue;
            }
            leases(topicId, nodeId).updateOwned(ownedMask, offsetMicros);
            return ownedMask;
        }
        return 0L;
    }

    void ensureLeases(Connection conn, short topicId, long nodeId, int startShard, ShardLeases l)
            throws SQLException {
        long offsetMicros = clock.offsetMicros();
        if (!l.needsRenew(offsetMicros)) {
            return;
        }
        l.renewLock.lock();
        try {
            offsetMicros = clock.offsetMicros();
            if (l.needsRenew(offsetMicros)) {
                acquireSingularShards(conn, topicId, nodeId, l.snapshotOwned() == 0L, startShard);
            }
        } finally {
            l.renewLock.unlock();
        }
    }

    /**
     * Single-statement SINGULAR claim for {@code autoCommit = true} connections using leased rows in
     * {@code varde.singular_shard} ({@code FOR SHARE} + same-node {@code busyMask}).
     *
     * @return the claimed rows (possibly empty), or {@code null} when the caller must fall back to
     *     the transactional path (ordering switched to FIFO, or a candidate has {@code cancel_requested_at}
     *     and needs cancel-on-claim drain)
     */
    @Nullable List<ClaimedRow> claimSingularSingleStatement(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        int startShard
    ) throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        ShardLeases l = leases(topicId, nodeId);
        ensureLeases(conn, topicId, nodeId, startShard, l);
        int initialPick = Math.min(8, Math.max(1, limit));
        long triedMask = 0L;

        long mask = l.tryCheckoutShards(initialPick);
        if (mask != 0L) {
            OwnedClaimRes first = runSingularOwnedClaim(conn, topicId, nodeId, limit, mask, l);
            triedMask |= first.confirmedMask();
            if (first.fallback()) {
                return null;
            }
            if (!first.canClaim() || !first.rows().isEmpty()) {
                return first.rows();
            }
        }

        // Sparse backlog: sweep any remaining free owned shards in one statement
        long remMask = l.tryCheckoutAllFree(triedMask);
        if (remMask != 0L) {
            OwnedClaimRes sweep = runSingularOwnedClaim(conn, topicId, nodeId, limit, remMask, l);
            triedMask |= sweep.confirmedMask();
            if (sweep.fallback()) {
                return null;
            }
            if (!sweep.canClaim() || !sweep.rows().isEmpty()) {
                return sweep.rows();
            }
        }

        // Work-steal if another node holds shards with ready work (or re-acquire expired shards)
        if (l.snapshotOwned() != -1L) {
            long refreshed = acquireSingularShards(conn, topicId, nodeId, true, startShard);
            long freshNew = refreshed & ~triedMask;
            if (freshNew != 0L) {
                long stolen = l.tryCheckoutAllFree(triedMask);
                if (stolen != 0L) {
                    OwnedClaimRes afterSteal = runSingularOwnedClaim(conn, topicId, nodeId, limit, stolen, l);
                    if (afterSteal.fallback()) {
                        return null;
                    }
                    return afterSteal.rows();
                }
            }
        }
        return List.of();
    }

    private record OwnedClaimRes(List<ClaimedRow> rows, boolean canClaim, boolean fallback, long confirmedMask) {}

    private OwnedClaimRes runSingularOwnedClaim(
        Connection conn,
        short topicId,
        long nodeId,
        int limit,
        long checkedOutMask,
        ShardLeases l
    ) throws SQLException {
        long confirmedMask = checkedOutMask;
        try {
            long offsetMicros = clock.offsetMicros();
            Short[] shardArr = maskToShardArray(checkedOutMask);
            int perShardLimit = ownedPerShardLimit(limit, shardArr.length);
            boolean dlHint = blockDeadLetterHint(topicId);

            for (int attempt = 0; attempt < 2; attempt++) {
                HotPlan.Pinned sql = dlHint ? CLAIM_SINGULAR_OWNED_LEAN_WITH_DL : CLAIM_SINGULAR_OWNED_LEAN_NO_DL;
                List<ClaimedRow> rows = new ArrayList<>();
                long ownedMask = 0L;
                boolean anyCancelled = false;
                boolean canClaim = false;
                short actualOrdering = -1;
                boolean actualBlockDl = false;
                boolean recordSucceeded = false;

                try (PreparedStatement ps = HotPlan.prepare(conn, sql)) {
                    int idx = 1;
                    ps.setLong(idx++, offsetMicros);
                    ps.setLong(idx++, nodeId);
                    ps.setShort(idx++, topicId);
                    ps.setArray(idx++, conn.createArrayOf("smallint", shardArr));
                    ps.setShort(idx++, topicId);
                    ps.setLong(idx++, nodeId);
                    ps.setShort(idx++, topicId);
                    ps.setShort(idx++, topicId);
                    ps.setShort(idx++, topicId);
                    ps.setShort(idx++, topicId);
                    if (dlHint) {
                        ps.setShort(idx++, topicId);
                    }
                    ps.setInt(idx++, perShardLimit);
                    ps.setInt(idx++, limit);
                    ps.setLong(idx++, nodeId);
                    try (ResultSet rs = HotPlan.executeQuery(ps)) {
                        while (rs.next()) {
                            rs.getLong(1);
                            if (rs.wasNull()) {
                                ownedMask = rs.getLong(13);
                                anyCancelled = rs.getBoolean(14);
                                canClaim = rs.getBoolean(15);
                                actualOrdering = rs.getShort(16);
                                actualBlockDl = rs.getBoolean(17);
                                recordSucceeded = rs.getBoolean(18);
                            } else {
                                rows.add(PostgresProtocol.readClaimedRow(rs));
                            }
                        }
                    }
                }

                recordSucceededHint(topicId, recordSucceeded);
                if (actualOrdering == 0) {
                    recordOrderingHint(topicId, (short) 0);
                    return new OwnedClaimRes(List.of(), canClaim, true, 0L);
                }
                if (actualOrdering != 1 || !canClaim) {
                    return new OwnedClaimRes(List.of(), false, false, 0L);
                }
                if (actualBlockDl != dlHint) {
                    recordBlockDeadLetterHint(topicId, actualBlockDl);
                    dlHint = actualBlockDl;
                    continue;
                }
                confirmedMask = ownedMask;
                if (anyCancelled) {
                    return new OwnedClaimRes(List.of(), true, true, ownedMask);
                }
                rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
                return new OwnedClaimRes(rows, true, false, ownedMask);
            }
            return new OwnedClaimRes(List.of(), true, true, 0L);
        } finally {
            l.releaseShards(checkedOutMask, confirmedMask);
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
            ps.setLong(2, offsetMicros);
            ps.setLong(3, nodeId);
            ps.setShort(4, topicId);
            ps.setInt(5, start);
            ps.setShort(6, topicId);
            ps.setShort(7, topicId);
            ps.setInt(8, budget);
            ps.setLong(9, nodeId);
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
        recordBlockDeadLetterHint(topicId, blockDeadLetter);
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
        ShardLockResult first = lockReadyShardsRange(conn, topicId, nodeId, start, 0, budget);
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
            ShardLockResult next = lockReadyShardsRange(conn, topicId, nodeId, start, nextOffset, budget);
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

    private ShardLockResult lockReadyShardsRange(
        Connection conn,
        short topicId,
        long nodeId,
        int start,
        int fromOffset,
        int budget
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, LOCK_SHARDS_RANGE)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setInt(2, fromOffset);
            ps.setInt(3, start);
            ps.setShort(4, topicId);
            ps.setShort(5, topicId);
            ps.setInt(6, budget);
            ps.setLong(7, nodeId);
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
