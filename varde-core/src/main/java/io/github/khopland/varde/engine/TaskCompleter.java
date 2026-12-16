package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import org.jspecify.annotations.Nullable;

/**
 * Fenced completion, cancellation, filtering, rescheduling, and failure/backoff transitions in plain Java + SQL.
 */
final class TaskCompleter {


    private final DbClock clock;
    private final TaskClaimer claimer;

    TaskCompleter(DbClock clock, TaskClaimer claimer) {
        this.clock = clock;
        this.claimer = claimer;
    }

    int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, boolean hasBatch) throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        if (!hasBatch) {
            try (PreparedStatement ps = HotPlan.prepare(conn, FINISH_ACTIVE_LEAN)) {
                ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
                ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
                ps.setLong(3, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    rs.next();
                    if (rs.getBoolean(1)) {
                        return rs.getInt(2);
                    }
                }
            }
        }
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 1);
    }

    int cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 2);
    }

    private static final String SQL_FINISH_ACTIVE = Sql.load("complete/finish_active");

    static final String SQL_FINISH_ACTIVE_LEAN = Sql.load("complete/finish_active_lean");

    static final String SQL_FINISH_ACTIVE_SUCCEEDED =
        SQL_FINISH_ACTIVE.formatted(BatchSql.track("del", BatchSql.SUCCEEDED));

    private static final String SQL_FINISH_ACTIVE_CANCELLED =
        SQL_FINISH_ACTIVE.formatted(BatchSql.track("del", BatchSql.CANCELLED));

    private static final HotPlan.Pinned FINISH_ACTIVE_LEAN = HotPlan.pin(SQL_FINISH_ACTIVE_LEAN);
    private static final HotPlan.Pinned FINISH_ACTIVE_SUCCEEDED = HotPlan.pin(SQL_FINISH_ACTIVE_SUCCEEDED);
    private static final HotPlan.Pinned FINISH_ACTIVE_CANCELLED = HotPlan.pin(SQL_FINISH_ACTIVE_CANCELLED);

    private int finishActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, short outcomeCode)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        HotPlan.Pinned sql = outcomeCode == 2 ? FINISH_ACTIVE_CANCELLED : FINISH_ACTIVE_SUCCEEDED;
        try (PreparedStatement ps = HotPlan.prepare(conn, sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            ps.setLong(4, clock.offsetMicros());
            ps.setShort(5, outcomeCode);
            ps.setShort(6, outcomeCode);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    static final String SQL_FILTER = Sql.load("complete/filter").formatted(BatchSql.track("del", BatchSql.FILTERED));
    private static final HotPlan.Pinned FILTER = HotPlan.pin(SQL_FILTER);

    int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, FILTER)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(3, conn.createArrayOf("text", reasons));
            ps.setLong(4, nodeId);
            ps.setLong(5, clock.offsetMicros());
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    /**
     * Single-RTT E1 {@code completeAndClaim} for FIFO topics (full path: writes {@code task_outcome},
     * tracks {@code varde.batch}, and drains cancel-requested ready rows).
     */
    static final String SQL_COMPLETE_AND_CLAIM_FIFO = Sql.load("complete/complete_and_claim_fifo")
        .formatted(BatchSql.track("del", BatchSql.SUCCEEDED, "cancelled", BatchSql.CANCELLED));

    /**
     * Lean single-RTT E1 {@code completeAndClaim} for FIFO topics: omits {@code task_outcome},
     * {@code varde.batch}, and cancel drain when succeeded retention is 0, no completing task belongs
     * to a batch, and no cancel-requested ready rows exist on the topic.
     */
    static final String SQL_COMPLETE_AND_CLAIM_FIFO_LEAN = Sql.load("complete/complete_and_claim_fifo_lean");

    /**
     * Statement 1 of 2-RTT {@code completeAndClaim} for SINGULAR topics (full path).
     */
    static final String SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR = Sql.load("complete/complete_and_lock_shards_singular")
        .formatted(BatchSql.track("del", BatchSql.SUCCEEDED));

    /** Lean Statement 1 of 2-RTT {@code completeAndClaim} for SINGULAR topics (no outcomes, no batches). */
    static final String SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN =
        Sql.load("complete/complete_and_lock_shards_singular_lean");

    /** 1-RTT auto-commit E1 {@code completeAndClaim} for SINGULAR topics using leased {@code varde.singular_shard} rows. */
    static final String SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_NO_DL = singularOwnedCompleteAndClaimSql(false);
    static final String SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_WITH_DL = singularOwnedCompleteAndClaimSql(true);

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_FIFO = HotPlan.pin(SQL_COMPLETE_AND_CLAIM_FIFO);
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_FIFO_LEAN = HotPlan.pin(SQL_COMPLETE_AND_CLAIM_FIFO_LEAN);
    private static final HotPlan.Pinned COMPLETE_AND_LOCK_SHARDS_SINGULAR = HotPlan.pin(SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR);
    private static final HotPlan.Pinned COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN =
        HotPlan.pin(SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN);
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_NO_DL =
        HotPlan.pin(SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_NO_DL);
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_WITH_DL =
        HotPlan.pin(SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_WITH_DL);

    private static String singularOwnedCompleteAndClaimSql(boolean blockDeadLetter) {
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
            uniq AS (
                SELECT DISTINCT u.id, u.claims
                FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
            ),
            done_locked AS MATERIALIZED (
                SELECT q.ctid AS tid, q.batch_id
                FROM uniq u
                JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
                WHERE q.node_id = ?
                  AND q.state   = 1
                ORDER BY q.task_id ASC
                FOR UPDATE OF q
            ),
            gate AS MATERIALIZED (
                SELECT
                    (SELECT count(*)::int FROM done_locked) AS matched,
                    ?::int AS expected,
                    (COALESCE((SELECT NOT c.record_succeeded FROM ctx c), false)
                        AND NOT EXISTS (SELECT 1 FROM done_locked dl WHERE dl.batch_id IS NOT NULL)) AS lean_ok
            ),
            del AS (
                DELETE FROM varde.run_queue q
                WHERE (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
                  AND q.ctid = ANY (ARRAY(SELECT dl.tid FROM done_locked dl))
                RETURNING q.task_id
            ),
            owned AS MATERIALIZED (
                SELECT ss.lane_shard
                FROM unnest(?::smallint[]) AS u(shard)
                JOIN varde.singular_shard ss
                  ON ss.topic_id = ? AND ss.lane_shard = u.shard
                WHERE ss.node_id = ?
                  AND ss.lease_until > (SELECT ts.wall_now FROM ts)
                  AND (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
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
                  AND NOT EXISTS (SELECT 1 FROM del d WHERE d.task_id = a.task_id)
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
                   0::smallint AS actual_ordering, false AS actual_block_dl, false AS record_succeeded,
                   0::int AS done_count, false AS lean_ok
            FROM claimed c
            UNION ALL
            SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
                   NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint, NULL::boolean,
                   COALESCE((SELECT bit_or(1::bigint << o.lane_shard) FROM owned o), 0::bigint),
                   (SELECT hc.any_cancelled FROM has_cancelled hc),
                   COALESCE((SELECT cx.can_claim FROM ctx cx), false),
                   COALESCE((SELECT cx.ordering FROM ctx cx), -1::smallint),
                   COALESCE((SELECT cx.block_lane_on_dead_letter FROM ctx cx), false),
                   COALESCE((SELECT cx.record_succeeded FROM ctx cx), false),
                   (SELECT g.matched FROM gate g),
                   (SELECT g.lean_ok FROM gate g)
            """).formatted(blockDeadLetter ? "true" : "false");
    }

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        boolean hasBatch,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0) {
            return claimer.claim(conn, topicId, nodeId, claimLimit, startShard);
        }
        if (claimLimit <= 0) {
            int done = completeBatch(conn, nodeId, doneTaskIds, doneClaims, hasBatch);
            if (done < expected) {
                throw fencedException(expected, done);
            }
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();
        short hint = claimer.orderingHint(topicId);
        if (hint == 1) {
            return completeAndClaimSingular(
                conn, nodeId, doneTaskIds, doneClaims, expected, hasBatch, topicId, claimLimit, startShard, offsetMicros
            );
        }
        return completeAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, hasBatch, topicId, claimLimit, startShard, offsetMicros
        );
    }

    private List<ClaimedRow> completeAndClaimFifo(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        boolean hasBatch,
        short topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        FifoCompleteAndClaim res = runCompleteAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, hasBatch, topicId, claimLimit, offsetMicros
        );
        Instant txNow = res.txNow();
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null && txNow != null) {
            claimer.recordOrderingHint(topicId, redirectOrdering);
            return claimer.claimSingular(conn, topicId, res.blockDl(), nodeId, claimLimit, startShard, txNow);
        }
        return res.rows();
    }

    /**
     * Single-statement FIFO E1 {@code completeAndClaim}, safe to run with {@code autoCommit = true}.
     * A fenced batch throws {@code SQLSTATE_FENCED} after the statement made zero changes.
     *
     * @return the next claimed batch, or {@code null} when the batch was completed but the topic's
     *     actual ordering did not match the hint: the ordering hint is updated and the caller must
     *     claim separately
     */
    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        boolean hasBatch,
        short topicId,
        int claimLimit
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0 || claimLimit <= 0) {
            throw new IllegalArgumentException("single-statement completeAndClaim needs tasks and a claim limit");
        }
        FifoCompleteAndClaim res = runCompleteAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, hasBatch, topicId, claimLimit, clock.offsetMicros()
        );
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null) {
            claimer.recordOrderingHint(topicId, redirectOrdering);
            return null;
        }
        return res.rows();
    }

    private static int countUnique(long[] ids) {
        int n = ids.length;
        if (n <= 1) {
            return n;
        }
        // Fast zero-allocation check: claimed batches are already unique and sorted ascending
        boolean strictlyIncreasing = true;
        for (int i = 1; i < n; i++) {
            if (ids[i] <= ids[i - 1]) {
                strictlyIncreasing = false;
                break;
            }
        }
        if (strictlyIncreasing) {
            return n;
        }
        Set<Long> uniqueIds = HashSet.newHashSet(n);
        for (long id : ids) {
            uniqueIds.add(id);
        }
        return uniqueIds.size();
    }

    private FifoCompleteAndClaim runCompleteAndClaimFifo(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        boolean hasBatch,
        short topicId,
        int claimLimit,
        long offsetMicros
    ) throws SQLException {
        if (!hasBatch && !claimer.recordSucceededHint(topicId)) {
            int doneCount = 0;
            Short ordering = null;
            boolean blockDl = false;
            boolean canClaim = false;
            Instant txNow = null;
            boolean leanOk = false;
            boolean recordSucceeded = false;
            List<ClaimedRow> rows = new ArrayList<>();

            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_CLAIM_FIFO_LEAN)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, nodeId);
                ps.setLong(3, offsetMicros);
                ps.setShort(4, topicId);
                ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(7, nodeId);
                ps.setLong(8, expected);
                ps.setLong(9, nodeId);
                ps.setShort(10, topicId);
                ps.setInt(11, claimLimit);
                ps.setLong(12, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    while (rs.next()) {
                        rs.getLong(1);
                        if (rs.wasNull()) {
                            doneCount = rs.getInt(13);
                            Object ordObj = rs.getObject(14);
                            ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                            blockDl = rs.getBoolean(15);
                            canClaim = rs.getBoolean(16);
                            txNow = rs.getTimestamp(17).toInstant();
                            leanOk = rs.getBoolean(18);
                            recordSucceeded = rs.getBoolean(19);
                        } else {
                            rows.add(PostgresProtocol.readClaimedRow(rs));
                        }
                    }
                }
            }
            if (recordSucceeded) {
                claimer.recordSucceededHint(topicId, true);
            }
            if (leanOk) {
                if (doneCount < expected) {
                    throw fencedException(expected, doneCount);
                }
                if (ordering == null || !canClaim || txNow == null) {
                    return new FifoCompleteAndClaim(List.of(), null, false, txNow);
                }
                if (ordering != 0) {
                    return new FifoCompleteAndClaim(List.of(), ordering, blockDl, txNow);
                }
                rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
                return new FifoCompleteAndClaim(rows, null, blockDl, txNow);
            }
            // lean_ok was false -> zero changes made; fall through to the full statement
        }

        int doneCount = 0;
        Short ordering = null;
        boolean blockDl = false;
        boolean canClaim = false;
        Instant txNow = null;
        Boolean recordSucceeded = null;
        List<ClaimedRow> rows = new ArrayList<>();

        try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_CLAIM_FIFO)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
            ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
            ps.setLong(7, nodeId);
            ps.setLong(8, expected);
            ps.setLong(9, nodeId);
            ps.setShort(10, topicId);
            ps.setInt(11, claimLimit);
            ps.setShort(12, topicId);
            ps.setInt(13, claimLimit);
            ps.setLong(14, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        doneCount = rs.getInt(13);
                        Object ordObj = rs.getObject(14);
                        ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                        blockDl = rs.getBoolean(15);
                        canClaim = rs.getBoolean(16);
                        txNow = rs.getTimestamp(17).toInstant();
                        Object rsObj = rs.getObject(18);
                        recordSucceeded = rsObj == null ? null : (Boolean) rsObj;
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }
        if (recordSucceeded != null) {
            claimer.recordSucceededHint(topicId, recordSucceeded);
        }

        if (doneCount < expected) {
            // The gate failed: the statement deleted, inserted and claimed nothing
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim || txNow == null) {
            return new FifoCompleteAndClaim(List.of(), null, false, txNow);
        }
        if (ordering != 0) {
            return new FifoCompleteAndClaim(List.of(), ordering, blockDl, txNow);
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return new FifoCompleteAndClaim(rows, null, blockDl, txNow);
    }

    private record FifoCompleteAndClaim(
        List<ClaimedRow> rows,
        @Nullable Short redirectOrdering,
        boolean blockDl,
        @Nullable Instant txNow
    ) {}

    /**
     * Single-statement SINGULAR E1 {@code completeAndClaim} for {@code autoCommit = true} connections.
     *
     * <p>Zero-write atomicity: if any task is fenced ({@code matched < expected}), nothing is deleted
     * or claimed and {@code SQLSTATE_FENCED} is thrown. If {@code lean_ok} is false (topic records
     * succeeded outcomes or a task belongs to a batch), nothing is deleted or claimed and {@code null}
     * is returned so the caller falls back to the transactional {@link #completeAndClaim}.
     *
     * <p>When {@code lean_ok} is true and all tasks complete, returns the claimed rows (or an empty
     * list if those shards ran dry, the topic is paused/switched to FIFO, or a cancel-drain is needed;
     * the completed tasks are already committed).
     */
    @Nullable List<ClaimedRow> completeAndClaimSingularSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        if (doneTaskIds.length == 0) {
            return claimer.claimSingularSingleStatement(conn, topicId, nodeId, claimLimit, startShard);
        }
        int expected = countUnique(doneTaskIds);
        TaskClaimer.ShardLeases l = claimer.leases(topicId, nodeId);
        claimer.ensureLeases(conn, topicId, nodeId, startShard, l);

        int pickCount = claimLimit <= 0 ? 0 : Math.min(8, Math.max(1, claimLimit));
        long checkedOutMask = pickCount > 0 ? l.tryCheckoutShards(pickCount) : 0L;
        long confirmedMask = checkedOutMask;
        try {
            long offsetMicros = clock.offsetMicros();
            Short[] shardArr = TaskClaimer.maskToShardArray(checkedOutMask);
            int perShardLimit = TaskClaimer.ownedPerShardLimit(Math.max(1, claimLimit), shardArr.length);
            boolean dlHint = claimer.blockDeadLetterHint(topicId);
            HotPlan.Pinned sql = dlHint
                ? COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_WITH_DL
                : COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_NO_DL;

            List<ClaimedRow> rows = new ArrayList<>();
            long ownedMask = 0L;
            boolean canClaim = false;
            short actualOrdering = -1;
            boolean actualBlockDl = false;
            boolean recordSucceeded = false;
            int doneCount = 0;
            boolean leanOk = false;

            try (PreparedStatement ps = HotPlan.prepare(conn, sql)) {
                int idx = 1;
                ps.setLong(idx++, offsetMicros);
                ps.setLong(idx++, nodeId);
                ps.setShort(idx++, topicId);
                ps.setArray(idx++, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(idx++, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(idx++, nodeId);
                ps.setInt(idx++, expected);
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
                ps.setInt(idx++, Math.max(0, claimLimit));
                ps.setLong(idx++, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    while (rs.next()) {
                        rs.getLong(1);
                        if (rs.wasNull()) {
                            ownedMask = rs.getLong(13);
                            canClaim = rs.getBoolean(15);
                            actualOrdering = rs.getShort(16);
                            actualBlockDl = rs.getBoolean(17);
                            recordSucceeded = rs.getBoolean(18);
                            doneCount = rs.getInt(19);
                            leanOk = rs.getBoolean(20);
                        } else {
                            rows.add(PostgresProtocol.readClaimedRow(rs));
                        }
                    }
                }
            }

            claimer.recordSucceededHint(topicId, recordSucceeded);
            if (actualOrdering == 0 || actualOrdering == 1) {
                claimer.recordOrderingHint(topicId, actualOrdering);
                if (actualOrdering == 1) {
                    claimer.recordBlockDeadLetterHint(topicId, actualBlockDl);
                }
            }
            if (doneCount < expected) {
                throw fencedException(expected, doneCount);
            }
            if (!leanOk) {
                // Zero writes occurred; caller falls back to transactional completeAndClaim
                return null;
            }
            if (canClaim && actualOrdering == 1 && actualBlockDl == dlHint) {
                confirmedMask = ownedMask;
            }
            rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
            return rows;
        } finally {
            if (checkedOutMask != 0L) {
                l.releaseShards(checkedOutMask, confirmedMask);
            }
        }
    }

    private List<ClaimedRow> completeAndClaimSingular(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        boolean hasBatch,
        short topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        int start = startShard & 63;
        int budget = TaskClaimer.shardBudget(claimLimit);

        int doneCount = 0;
        Short ordering = null;
        boolean blockDl = false;
        boolean canClaim = false;
        Instant txNow = null;
        Short[] lockedShards = new Short[0];
        int lastOff = -1;
        boolean completed = false;

        if (!hasBatch && !claimer.recordSucceededHint(topicId)) {
            boolean leanOk;
            boolean recordSucceeded;
            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, offsetMicros);
                ps.setLong(3, nodeId);
                ps.setShort(4, topicId);
                ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(7, nodeId);
                ps.setInt(8, expected);
                ps.setInt(9, start);
                ps.setShort(10, topicId);
                ps.setShort(11, topicId);
                ps.setInt(12, budget);
                ps.setLong(13, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    rs.next();
                    doneCount = rs.getInt(1);
                    Object ordObj = rs.getObject(2);
                    ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                    blockDl = rs.getBoolean(3);
                    canClaim = rs.getBoolean(4);
                    txNow = rs.getTimestamp(5).toInstant();
                    lockedShards = TaskClaimer.readShortArray(rs, 6);
                    lastOff = rs.getInt(7);
                    leanOk = rs.getBoolean(8);
                    recordSucceeded = rs.getBoolean(9);
                }
            }
            if (recordSucceeded) {
                claimer.recordSucceededHint(topicId, true);
            }
            completed = leanOk;
        }

        if (!completed) {
            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_LOCK_SHARDS_SINGULAR)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, offsetMicros);
                ps.setLong(3, nodeId);
                ps.setShort(4, topicId);
                ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(7, nodeId);
                ps.setInt(8, expected);
                ps.setInt(9, start);
                ps.setShort(10, topicId);
                ps.setShort(11, topicId);
                ps.setInt(12, budget);
                ps.setLong(13, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    rs.next();
                    doneCount = rs.getInt(1);
                    Object ordObj = rs.getObject(2);
                    ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                    blockDl = rs.getBoolean(3);
                    canClaim = rs.getBoolean(4);
                    txNow = rs.getTimestamp(5).toInstant();
                    lockedShards = TaskClaimer.readShortArray(rs, 6);
                    lastOff = rs.getInt(7);
                    claimer.recordSucceededHint(topicId, rs.getBoolean(8));
                }
            }
        }

        if (doneCount < expected) {
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim || txNow == null) {
            return List.of();
        }
        if (ordering == 0) {
            claimer.recordOrderingHint(topicId, (short) 0);
            return claimer.claimFifoBody(conn, topicId, nodeId, claimLimit, txNow);
        }
        return claimer.claimSingularFromLockedShards(
            conn, topicId, blockDl, nodeId, claimLimit, start, txNow, lockedShards, lastOff, budget
        );
    }

    private static SQLException fencedException(int expected, int done) {
        return new SQLException(
            "Fenced completion: expected " + expected + ", completed " + done,
            PostgresProtocol.SQLSTATE_FENCED
        );
    }
}
