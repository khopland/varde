package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.FailOutcome;

import org.jspecify.annotations.Nullable;

/**
 * Fenced completion, cancellation, filtering, rescheduling, and failure/backoff transitions in plain Java + SQL.
 */
final class TaskCompleter {

    private static final long MAX_CUSTOM_RETRY_DELAY_MS = 315_360_000_000L; // 10 years

    private final DbClock clock;
    private final TaskClaimer claimer;

    TaskCompleter(DbClock clock, TaskClaimer claimer) {
        this.clock = clock;
        this.claimer = claimer;
    }

    int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 1);
    }

    int cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 2);
    }

    private static final String SQL_FINISH_ACTIVE = """
            WITH uniq AS (
                SELECT DISTINCT u.id, u.claims
                FROM unnest(?, ?) AS u(id, claims)
            ),
            del AS (
                DELETE FROM varde.run_queue q
                USING uniq u
                WHERE q.task_id = u.id
                  AND q.claims  = u.claims
                  AND q.node_id = ?
                  AND q.state   = 1
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
            ),
            %s
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
            )
            SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
                   d.topic_id, d.identifier, ?, d.claims, d.failures
            FROM del d
            """;

    private static final String SQL_FINISH_ACTIVE_SUCCEEDED =
        SQL_FINISH_ACTIVE.formatted(BatchSql.track("del", BatchSql.SUCCEEDED));

    private static final String SQL_FINISH_ACTIVE_CANCELLED =
        SQL_FINISH_ACTIVE.formatted(BatchSql.track("del", BatchSql.CANCELLED));

    private int finishActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, short outcomeCode)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = outcomeCode == 2 ? SQL_FINISH_ACTIVE_CANCELLED : SQL_FINISH_ACTIVE_SUCCEEDED;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            ps.setLong(4, clock.offsetMicros());
            ps.setShort(5, outcomeCode);
            return ps.executeUpdate();
        }
    }

    private static final String SQL_FILTER = """
            WITH uniq AS (
                SELECT DISTINCT ON (u.id) u.id, u.claims, u.reason
                FROM unnest(?, ?, ?) AS u(id, claims, reason)
                ORDER BY u.id
            ),
            del AS (
                DELETE FROM varde.run_queue q
                USING uniq u
                WHERE q.task_id = u.id
                  AND q.claims  = u.claims
                  AND q.node_id = ?
                  AND q.state   = 1
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, u.reason, q.batch_id
            ),
            %s
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
            )
            SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
                   d.topic_id, d.identifier, 5, d.claims, d.failures, d.reason
            FROM del d
            """.formatted(BatchSql.track("del", BatchSql.FILTERED));

    int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = SQL_FILTER;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(3, conn.createArrayOf("text", reasons));
            ps.setLong(4, nodeId);
            ps.setLong(5, clock.offsetMicros());
            return ps.executeUpdate();
        }
    }

    /**
     * Single-RTT E1 {@code completeAndClaim} for FIFO topics, atomic on its own so it is safe under
     * {@code autoCommit = true}.
     *
     * <p>{@code locked} first locks every still-owned {@code (task_id, claims)} row ({@code node_id} and
     * {@code state = 1} fenced) with {@code FOR UPDATE}. Every write — the completion {@code DELETE}, the
     * {@code task_outcome} inserts, the cancel drain and the next-batch claim — is gated on {@code gate.ok}:
     * all {@code expected} unique tasks are still owned. A fenced batch therefore makes zero changes and
     * reports {@code done_count = 0}, which the caller turns into {@code SQLSTATE_FENCED}. Rows locked by
     * {@code locked} cannot change before the {@code DELETE}, so a passed gate always deletes all of them.
     * The claim additionally requires a live node and an unpaused FIFO topic.
     */
    static final String SQL_COMPLETE_AND_CLAIM_FIFO = """
        WITH ts AS (
            SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
        ),
        ctx AS (
            SELECT
                t.ordering,
                t.block_lane_on_dead_letter,
                (t.paused_at IS NULL AND EXISTS (
                    SELECT 1 FROM varde.node n
                    WHERE n.id = ?
                      AND n.stopped_at IS NULL
                      AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
                )) AS can_claim
            FROM varde.topic t
            WHERE t.id = ?
        ),
        uniq AS (
            SELECT DISTINCT u.id, u.claims
            FROM unnest(?, ?) AS u(id, claims)
        ),
        locked AS MATERIALIZED (
            SELECT q.task_id
            FROM uniq u
            JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
            WHERE q.node_id = ?
              AND q.state   = 1
            FOR UPDATE OF q
        ),
        gate AS (
            SELECT ((SELECT count(*) FROM locked) = ?) AS ok
        ),
        del AS (
            DELETE FROM varde.run_queue q
            USING uniq u
            WHERE (SELECT g.ok FROM gate g)
              AND q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
        ),
        del_stats AS (
            SELECT count(*)::int AS done_count FROM del
        ),
        cancelled AS (
            DELETE FROM varde.run_queue q
            WHERE q.task_id IN (
                SELECT q2.task_id
                FROM varde.run_queue q2
                WHERE (SELECT g.ok FROM gate g)
                  AND (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
                  AND q2.topic_id = ?
                  AND q2.state = 0
                  AND q2.cancel_requested_at IS NOT NULL
                ORDER BY q2.priority DESC, q2.task_id ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
        ),
        ins_outcomes AS (
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
            )
            SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
                   d.topic_id, d.identifier, 1, d.claims, d.failures
            FROM del d
            UNION ALL
            SELECT c.task_id, c.created_at, (SELECT tx_now FROM ts),
                   c.topic_id, c.identifier, 2, c.claims, c.failures
            FROM cancelled c
        ),
        %s,
        picked AS (
            SELECT q.ctid AS tid, q.task_id
            FROM varde.run_queue q
            WHERE (SELECT g.ok FROM gate g)
              AND (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
              AND q.topic_id = ?
              AND q.state = 0
              AND q.lane_shard IS NULL
              AND q.cancel_requested_at IS NULL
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
            WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
            RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures
        )
        SELECT NULL::bigint AS task_id, NULL::timestamptz AS created_at, NULL::text AS identifier,
               NULL::int AS claims, NULL::int AS failures,
               NULL::text AS content_type, NULL::bytea AS payload, NULL::jsonb AS headers,
               NULL::jsonb AS system_meta, NULL::bigint AS parent_id, NULL::bigint AS root_id,
               ds.done_count, c.ordering, c.block_lane_on_dead_letter, c.can_claim, ts.tx_now
        FROM del_stats ds
        CROSS JOIN ts
        LEFT JOIN ctx c ON true
        UNION ALL
        SELECT cl.task_id, cl.created_at, cl.identifier, cl.claims, cl.failures,
               b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id,
               NULL::int, NULL::smallint, NULL::boolean, NULL::boolean, NULL::timestamptz
        FROM claimed cl
        JOIN varde.task_body b ON b.created_at = cl.created_at AND b.id = cl.task_id
        """.formatted(BatchSql.track("del", BatchSql.SUCCEEDED, "cancelled", BatchSql.CANCELLED));

    /**
     * Statement 1 of 2-RTT {@code completeAndClaim} for SINGULAR topics: completes {@code doneTaskIds},
     * verifies node liveness + topic state, and only if all {@code expected} unique tasks completed,
     * acquires transaction advisory locks on ready shards so Statement 2 sees both the completed deletions
     * and every prior shard-lock holder's committed claims in a fresh {@code READ COMMITTED} snapshot.
     */
    static final String SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR = """
        WITH ts AS (
            SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
        ),
        ctx AS (
            SELECT
                t.ordering,
                t.block_lane_on_dead_letter,
                (t.paused_at IS NULL AND EXISTS (
                    SELECT 1 FROM varde.node n
                    WHERE n.id = ?
                      AND n.stopped_at IS NULL
                      AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
                )) AS can_claim
            FROM varde.topic t
            WHERE t.id = ?
        ),
        uniq AS (
            SELECT DISTINCT u.id, u.claims
            FROM unnest(?, ?) AS u(id, claims)
        ),
        del AS (
            DELETE FROM varde.run_queue q
            USING uniq u
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
        ),
        del_stats AS (
            SELECT count(*)::int AS done_count FROM del
        ),
        ins_done AS (
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
            )
            SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
                   d.topic_id, d.identifier, 1, d.claims, d.failures
            FROM del d
        ),
        %s,
        locked_shards AS MATERIALIZED (
            SELECT g.o AS off, sh.s AS lane_shard
            FROM generate_series(
                0,
                CASE WHEN (SELECT ds.done_count = ? FROM del_stats ds)
                      AND COALESCE((SELECT c.can_claim AND c.ordering = 1 FROM ctx c), false)
                     THEN 63 ELSE -1 END
            ) AS g(o)
            CROSS JOIN LATERAL (SELECT ((? + g.o) & 63)::smallint AS s) AS sh
            CROSS JOIN LATERAL (
                SELECT 1 AS has_work
                FROM varde.run_queue q
                WHERE q.topic_id = ?
                  AND q.lane_shard = sh.s
                  AND q.state = 0
                  AND q.lane_shard IS NOT NULL
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT 1
            ) w
            WHERE CASE
                WHEN w.has_work = 1 THEN pg_try_advisory_xact_lock(1001, ? | sh.s::int)
                ELSE false
            END
            LIMIT ?
        )
        SELECT
            ds.done_count,
            c.ordering,
            c.block_lane_on_dead_letter,
            c.can_claim,
            ts.tx_now,
            COALESCE((SELECT array_agg(ls.lane_shard ORDER BY ls.off) FROM locked_shards ls), '{}'::smallint[]) AS shards,
            COALESCE((SELECT max(ls.off) FROM locked_shards ls), -1) AS last_off
        FROM del_stats ds
        CROSS JOIN ts
        LEFT JOIN ctx c ON true
        """.formatted(BatchSql.track("del", BatchSql.SUCCEEDED));

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0) {
            return claimer.claim(conn, topicId, nodeId, claimLimit, startShard);
        }
        if (claimLimit <= 0) {
            int done = completeBatch(conn, nodeId, doneTaskIds, doneClaims);
            if (done < expected) {
                throw fencedException(expected, done);
            }
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();
        if (claimer.orderingHint(topicId) == 1) {
            return completeAndClaimSingular(
                conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, startShard, offsetMicros
            );
        }
        return completeAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, startShard, offsetMicros
        );
    }

    private List<ClaimedRow> completeAndClaimFifo(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        short topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        FifoCompleteAndClaim res = runCompleteAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, offsetMicros
        );
        Instant txNow = res.txNow();
        if (res.redirectToSingular() && txNow != null) {
            claimer.recordOrderingHint(topicId, (short) 1);
            return claimer.claimSingular(conn, topicId, res.blockDl(), nodeId, claimLimit, startShard, txNow);
        }
        return res.rows();
    }

    /**
     * Single-statement FIFO E1 {@code completeAndClaim}, safe to run with {@code autoCommit = true}
     * (see {@link #SQL_COMPLETE_AND_CLAIM_FIFO}). A fenced batch throws {@code SQLSTATE_FENCED} after the
     * statement made zero changes.
     *
     * @return the next claimed batch, or {@code null} when the batch was completed but the topic turned
     *     out to be {@code SINGULAR}: the ordering hint is updated and the caller must claim separately
     *     inside an explicit transaction
     */
    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0 || claimLimit <= 0) {
            throw new IllegalArgumentException("single-statement completeAndClaim needs tasks and a claim limit");
        }
        FifoCompleteAndClaim res = runCompleteAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, clock.offsetMicros()
        );
        if (res.redirectToSingular()) {
            claimer.recordOrderingHint(topicId, (short) 1);
            return null;
        }
        return res.rows();
    }

    private static int countUnique(long[] ids) {
        Set<Long> uniqueIds = new HashSet<>();
        for (long id : ids) {
            uniqueIds.add(id);
        }
        return uniqueIds.size();
    }

    private static FifoCompleteAndClaim runCompleteAndClaimFifo(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        short topicId,
        int claimLimit,
        long offsetMicros
    ) throws SQLException {
        int doneCount = 0;
        Short ordering = null;
        boolean blockDl = false;
        boolean canClaim = false;
        Instant txNow = null;
        List<ClaimedRow> rows = new ArrayList<>();

        try (PreparedStatement ps = conn.prepareStatement(SQL_COMPLETE_AND_CLAIM_FIFO)) {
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
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        doneCount = rs.getInt(12);
                        Object ordObj = rs.getObject(13);
                        ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                        blockDl = rs.getBoolean(14);
                        canClaim = rs.getBoolean(15);
                        txNow = rs.getTimestamp(16).toInstant();
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }

        if (doneCount < expected) {
            // The gate failed: the statement deleted, inserted and claimed nothing
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim || txNow == null) {
            return new FifoCompleteAndClaim(List.of(), false, false, txNow);
        }
        if (ordering == 1) {
            return new FifoCompleteAndClaim(List.of(), true, blockDl, txNow);
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return new FifoCompleteAndClaim(rows, false, blockDl, txNow);
    }

    private record FifoCompleteAndClaim(
        List<ClaimedRow> rows,
        boolean redirectToSingular,
        boolean blockDl,
        @Nullable Instant txNow
    ) {}

    private List<ClaimedRow> completeAndClaimSingular(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        short topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        int start = startShard & 63;
        int budget = TaskClaimer.shardBudget(claimLimit);

        int doneCount;
        Short ordering;
        boolean blockDl;
        boolean canClaim;
        Instant txNow;
        Short[] lockedShards;
        int lastOff;

        try (PreparedStatement ps = conn.prepareStatement(SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
            ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
            ps.setLong(7, nodeId);
            ps.setInt(8, expected);
            ps.setInt(9, start);
            ps.setShort(10, topicId);
            ps.setInt(11, TaskClaimer.topicLockBase(topicId));
            ps.setInt(12, budget);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                doneCount = rs.getInt(1);
                Object ordObj = rs.getObject(2);
                ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                blockDl = rs.getBoolean(3);
                canClaim = rs.getBoolean(4);
                txNow = rs.getTimestamp(5).toInstant();
                lockedShards = TaskClaimer.readShortArray(rs, 6);
                lastOff = rs.getInt(7);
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

    /**
     * RTT 1 of batched {@code failBatch}: locks all matching active tasks in strictly ascending
     * {@code task_id} order ({@code FOR UPDATE OF q}, deadlock-free) and joins {@code varde.topic}
     * retry policies + DB transaction timestamp in one shot.
     */
    static final String SQL_FAIL_LOCK_AND_LOAD_POLICY = """
        WITH ts AS (
            SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
        )
        SELECT
            q.task_id,
            q.failures,
            q.first_failed_at,
            (q.cancel_requested_at IS NOT NULL) AS cancel_requested,
            t.retry_initial_ms,
            t.retry_multiplier,
            t.retry_max_ms,
            t.retry_jitter,
            t.retry_max_attempts,
            t.retry_budget_ms,
            ts.tx_now,
            q.topic_id
        FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
        JOIN varde.run_queue q
          ON q.task_id = u.id
         AND q.claims  = u.claims
         AND q.node_id = ?
         AND q.state   = 1
        JOIN varde.topic t ON t.id = q.topic_id
        CROSS JOIN ts
        ORDER BY q.task_id ASC
        FOR UPDATE OF q
        """;

    /**
     * Leading CTEs shared by every RTT-2 apply statement that records failures: appends one
     * {@code varde.task_attempt_error} row per failed attempt and trims that task's history to the latest
     * {@value #ATTEMPT_ERROR_CAP} attempts. Binds 7 parameters first: failed_at, node_id, then the
     * (id, attempt, topic_id, kind, error) arrays.
     */
    private static final String ERR_CTES = """
        err_in AS (
            SELECT e.id, e.attempt, e.topic_id, e.kind, e.err
            FROM unnest(?::bigint[], ?::int4[], ?::int2[], ?::int2[], ?::text[])
                 AS e(id, attempt, topic_id, kind, err)
        ),
        ins_err AS (
            INSERT INTO varde.task_attempt_error (task_id, attempt, topic_id, failed_at, node_id, kind, error)
            SELECT e.id, e.attempt, e.topic_id, ?::timestamptz, ?::bigint, e.kind, e.err
            FROM err_in e
            ON CONFLICT (task_id, attempt) DO NOTHING
        ),
        trim_err AS (
            DELETE FROM varde.task_attempt_error x
            USING err_in e
            WHERE x.task_id = e.id
              AND x.attempt <= e.attempt - %d
        )
        """.formatted(TaskCompleter.ATTEMPT_ERROR_CAP);

    /** Most recent failed attempts kept per task in {@code varde.task_attempt_error}. */
    static final int ATTEMPT_ERROR_CAP = 20;

    /** Number of parameters {@link #ERR_CTES} binds ahead of each apply statement's own parameters. */
    static final int ERR_PARAMS = 7;

    /** RTT 2 fast path for retry-only fail batches. */
    static final String SQL_FAIL_APPLY_RETRIES = "WITH " + ERR_CTES + """
        UPDATE varde.run_queue q
        SET state               = r.next_state,
            node_id             = NULL,
            failures            = r.new_failures,
            first_failed_at     = r.first_failed_at,
            run_at              = r.next_run,
            cancel_requested_at = NULL,
            progress            = NULL,
            progress_message    = NULL,
            progress_at         = NULL
        FROM unnest(?::bigint[], ?::int2[], ?::int4[], ?::timestamptz[], ?::timestamptz[])
             AS r(id, next_state, new_failures, first_failed_at, next_run)
        WHERE q.task_id = r.id
        """;

    /** RTT 2 fast path for dead-letter-only fail batches. */
    static final String SQL_FAIL_APPLY_DEAD_LETTERS = "WITH " + ERR_CTES + """
        , dead_in AS (
            SELECT u.id, u.new_failures, u.err
            FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, new_failures, err)
        ),
        del_dead AS (
            DELETE FROM varde.run_queue q
            USING dead_in d
            WHERE q.task_id = d.id
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, d.new_failures, d.err, q.batch_id
        ),
        %s
        INSERT INTO varde.dead_letter (
            task_id, topic_id, identifier, claims, failures,
            created_at, dead_at, content_type, payload, headers, system_meta, last_error,
            parent_id, root_id, batch_id
        )
        SELECT d.task_id, d.topic_id, d.identifier, d.claims, d.new_failures,
               d.created_at, ?, b.content_type, b.payload, b.headers, b.system_meta, d.err,
               b.parent_id, b.root_id, d.batch_id
        FROM del_dead d
        JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
        """.formatted(BatchSql.track("del_dead", BatchSql.DEAD_LETTERED));

    /** RTT 2 fast path for cancel-honored-only fail batches. */
    static final String SQL_FAIL_APPLY_CANCELS = """
        WITH cancel_in AS (
            SELECT u.id, u.err
            FROM unnest(?::bigint[], ?::text[]) AS u(id, err)
        ),
        del_cancel AS (
            DELETE FROM varde.run_queue q
            USING cancel_in c
            WHERE q.task_id = c.id
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, c.err, q.batch_id
        ),
        %s
        INSERT INTO varde.task_outcome (
            task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
        )
        SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures, d.err
        FROM del_cancel d
        """.formatted(BatchSql.track("del_cancel", BatchSql.CANCELLED));

    /** RTT 2 combined CTE for mixed fail batches (retries + dead letters + cancel-honored in 1 RTT). */
    static final String SQL_FAIL_APPLY_MIXED = "WITH " + ERR_CTES + """
        , cancel_in AS (
            SELECT u.id, u.err
            FROM unnest(?::bigint[], ?::text[]) AS u(id, err)
        ),
        del_cancel AS (
            DELETE FROM varde.run_queue q
            USING cancel_in c
            WHERE q.task_id = c.id
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, c.err, q.batch_id
        ),
        ins_cancel AS (
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
            )
            SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures, d.err
            FROM del_cancel d
        ),
        dead_in AS (
            SELECT u.id, u.new_failures, u.err
            FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, new_failures, err)
        ),
        del_dead AS (
            DELETE FROM varde.run_queue q
            USING dead_in d
            WHERE q.task_id = d.id
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, d.new_failures, d.err, q.batch_id
        ),
        ins_dead AS (
            INSERT INTO varde.dead_letter (
                task_id, topic_id, identifier, claims, failures,
                created_at, dead_at, content_type, payload, headers, system_meta, last_error,
                parent_id, root_id, batch_id
            )
            SELECT d.task_id, d.topic_id, d.identifier, d.claims, d.new_failures,
                   d.created_at, ?, b.content_type, b.payload, b.headers, b.system_meta, d.err,
                   b.parent_id, b.root_id, d.batch_id
            FROM del_dead d
            JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
        ),
        %s
        UPDATE varde.run_queue q
        SET state               = r.next_state,
            node_id             = NULL,
            failures            = r.new_failures,
            first_failed_at     = r.first_failed_at,
            run_at              = r.next_run,
            cancel_requested_at = NULL,
            progress            = NULL,
            progress_message    = NULL,
            progress_at         = NULL
        FROM unnest(?::bigint[], ?::int2[], ?::int4[], ?::timestamptz[], ?::timestamptz[])
             AS r(id, next_state, new_failures, first_failed_at, next_run)
        WHERE q.task_id = r.id
        """.formatted(BatchSql.track("del_cancel", BatchSql.CANCELLED, "del_dead", BatchSql.DEAD_LETTERED));

    /**
     * Fails a batch of active tasks (fenced by {@code task_id, claims, node_id, state = 1}) in 2 RTTs total
     * (1 RTT if all tasks are fenced), locking in ascending {@code task_id} order to prevent deadlocks.
     *
     * <p>{@code kinds}: {@code 0} = counted retry, {@code 1} = uncounted retry, {@code 2} = dead-letter immediately.
     */
    List<FailOutcome> failBatch(
        Connection conn,
        long nodeId,
        long[] taskIds,
        int[] claims,
        short[] kinds,
        @Nullable String[] errors,
        @Nullable Long[] retryInMs
    ) throws SQLException {
        if (taskIds.length == 0) {
            return List.of();
        }

        // Deduplicate by first occurrence of taskId (matches sequential stable-sort behavior)
        Map<Long, FailItem> byTaskId = new HashMap<>(taskIds.length * 2);
        List<FailItem> uniqueItems = new ArrayList<>(taskIds.length);
        for (int i = 0; i < taskIds.length; i++) {
            FailItem item = new FailItem(taskIds[i], claims[i], kinds[i], errors[i], retryInMs[i]);
            if (byTaskId.putIfAbsent(taskIds[i], item) == null) {
                uniqueItems.add(item);
            }
        }
        uniqueItems.sort(Comparator.comparingLong(FailItem::taskId));

        int n = uniqueItems.size();
        Long[] idArr = new Long[n];
        Integer[] claimArr = new Integer[n];
        for (int i = 0; i < n; i++) {
            FailItem item = uniqueItems.get(i);
            idArr[i] = item.taskId();
            claimArr[i] = item.claimToken();
        }

        // RTT 1: Lock matching active rows in ascending task_id order + load topic retry policies + txNow
        List<LockedFailRow> locked = new ArrayList<>(n);
        Instant now = null;
        try (PreparedStatement ps = conn.prepareStatement(SQL_FAIL_LOCK_AND_LOAD_POLICY)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", idArr));
            ps.setArray(3, conn.createArrayOf("int4", claimArr));
            ps.setLong(4, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp firstFailTs = rs.getTimestamp(3);
                    TopicRetryRow policy = new TopicRetryRow(
                        rs.getLong(5),
                        rs.getDouble(6),
                        rs.getLong(7),
                        rs.getDouble(8),
                        rs.getInt(9),
                        rs.getObject(10, Long.class)
                    );
                    if (now == null) {
                        now = rs.getTimestamp(11).toInstant();
                    }
                    locked.add(new LockedFailRow(
                        rs.getLong(1),
                        rs.getInt(2),
                        firstFailTs != null ? firstFailTs.toInstant() : null,
                        rs.getBoolean(4),
                        policy,
                        rs.getShort(12)
                    ));
                }
            }
        }

        if (locked.isEmpty() || now == null) {
            return List.of();
        }

        List<FailOutcome> outcomes = new ArrayList<>(locked.size());
        List<CancelApply> cancels = new ArrayList<>();
        List<DeadApply> deads = new ArrayList<>();
        List<RetryApply> retries = new ArrayList<>();
        List<ErrApply> errs = new ArrayList<>();

        for (LockedFailRow q : locked) {
            FailItem item = java.util.Objects.requireNonNull(byTaskId.get(q.taskId()));

            // If cancel was requested while running and handler failed (not explicit dead-letter), honor cancellation
            if (q.cancelRequested() && item.kind() != 2) {
                cancels.add(new CancelApply(q.taskId(), item.error()));
                outcomes.add(new FailOutcome(q.taskId(), false, null));
                continue;
            }

            TopicRetryRow policy = q.policy();
            int newFailures = (item.kind() == 1) ? q.failures() : q.failures() + 1;
            Instant firstFailedAt = (item.kind() == 1)
                ? q.firstFailedAt()
                : (q.firstFailedAt() != null ? q.firstFailedAt() : now);

            boolean exhaustedAttempts = newFailures >= policy.retryMaxAttempts();
            boolean exhaustedBudget = policy.retryBudgetMs() != null
                && firstFailedAt != null
                && java.time.Duration.between(firstFailedAt, now).toMillis() >= policy.retryBudgetMs();
            boolean isDead = (item.kind() == 2) || (item.kind() == 0 && (exhaustedAttempts || exhaustedBudget));

            errs.add(new ErrApply(q.taskId(), item.claimToken(), q.topicId(), item.kind(), item.error()));
            if (isDead) {
                deads.add(new DeadApply(q.taskId(), newFailures, item.error()));
                outcomes.add(new FailOutcome(q.taskId(), true, null));
            } else {
                long delayMs = computeBackoffMs(item.kind(), item.retryInMs(), newFailures, policy);
                Instant nextRun = now.plusMillis(delayMs);
                short nextState = delayMs == 0 ? (short) 0 : (short) 2;
                retries.add(new RetryApply(q.taskId(), nextState, newFailures, firstFailedAt, nextRun));
                outcomes.add(new FailOutcome(q.taskId(), false, nextRun));
            }
        }

        // RTT 2: Apply all transitions in 1 single statement
        int nonEmptyBuckets = (cancels.isEmpty() ? 0 : 1) + (deads.isEmpty() ? 0 : 1) + (retries.isEmpty() ? 0 : 1);
        AttemptErrors attemptErrors = new AttemptErrors(errs, now, nodeId);
        if (nonEmptyBuckets == 1) {
            if (!retries.isEmpty()) {
                applyRetryBatch(conn, retries, attemptErrors);
            } else if (!deads.isEmpty()) {
                applyDeadLetterBatch(conn, deads, now, attemptErrors);
            } else {
                applyCancelBatch(conn, cancels, now);
            }
        } else {
            applyMixedFailBatch(conn, cancels, deads, retries, now, attemptErrors);
        }

        return outcomes;
    }

    private static void applyRetryBatch(Connection conn, List<RetryApply> retries, AttemptErrors errors)
            throws SQLException {
        int n = retries.size();
        Long[] ids = new Long[n];
        Short[] states = new Short[n];
        Integer[] failures = new Integer[n];
        @Nullable Timestamp[] firstFailed = new @Nullable Timestamp[n];
        Timestamp[] nextRuns = new Timestamp[n];
        for (int i = 0; i < n; i++) {
            RetryApply r = retries.get(i);
            ids[i] = r.taskId();
            states[i] = r.nextState();
            failures[i] = r.newFailures();
            firstFailed[i] = DbClock.toTimestamp(r.firstFailedAt());
            nextRuns[i] = Timestamp.from(r.nextRun());
        }
        try (PreparedStatement ps = conn.prepareStatement(SQL_FAIL_APPLY_RETRIES)) {
            int o = errors.bind(conn, ps);
            ps.setArray(o + 1, conn.createArrayOf("bigint", ids));
            ps.setArray(o + 2, conn.createArrayOf("int2", states));
            ps.setArray(o + 3, conn.createArrayOf("int4", failures));
            ps.setArray(o + 4, conn.createArrayOf("timestamptz", firstFailed));
            ps.setArray(o + 5, conn.createArrayOf("timestamptz", nextRuns));
            ps.executeUpdate();
        }
    }

    private static void applyDeadLetterBatch(Connection conn, List<DeadApply> deads, Instant now, AttemptErrors attemptErrors)
            throws SQLException {
        int n = deads.size();
        Long[] ids = new Long[n];
        Integer[] failures = new Integer[n];
        @Nullable String[] errors = new @Nullable String[n];
        for (int i = 0; i < n; i++) {
            DeadApply d = deads.get(i);
            ids[i] = d.taskId();
            failures[i] = d.newFailures();
            errors[i] = d.error();
        }
        try (PreparedStatement ps = conn.prepareStatement(SQL_FAIL_APPLY_DEAD_LETTERS)) {
            int o = attemptErrors.bind(conn, ps);
            ps.setArray(o + 1, conn.createArrayOf("bigint", ids));
            ps.setArray(o + 2, conn.createArrayOf("int4", failures));
            ps.setArray(o + 3, conn.createArrayOf("text", errors));
            ps.setTimestamp(o + 4, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    private static void applyCancelBatch(Connection conn, List<CancelApply> cancels, Instant now) throws SQLException {
        int n = cancels.size();
        Long[] ids = new Long[n];
        @Nullable String[] errors = new @Nullable String[n];
        for (int i = 0; i < n; i++) {
            CancelApply c = cancels.get(i);
            ids[i] = c.taskId();
            errors[i] = c.error();
        }
        try (PreparedStatement ps = conn.prepareStatement(SQL_FAIL_APPLY_CANCELS)) {
            ps.setArray(1, conn.createArrayOf("bigint", ids));
            ps.setArray(2, conn.createArrayOf("text", errors));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    private static void applyMixedFailBatch(
        Connection conn,
        List<CancelApply> cancels,
        List<DeadApply> deads,
        List<RetryApply> retries,
        Instant now,
        AttemptErrors errors
    ) throws SQLException {
        Long[] cIds = new Long[cancels.size()];
        @Nullable String[] cErrs = new @Nullable String[cancels.size()];
        for (int i = 0; i < cancels.size(); i++) {
            CancelApply c = cancels.get(i);
            cIds[i] = c.taskId();
            cErrs[i] = c.error();
        }

        Long[] dIds = new Long[deads.size()];
        Integer[] dFails = new Integer[deads.size()];
        @Nullable String[] dErrs = new @Nullable String[deads.size()];
        for (int i = 0; i < deads.size(); i++) {
            DeadApply d = deads.get(i);
            dIds[i] = d.taskId();
            dFails[i] = d.newFailures();
            dErrs[i] = d.error();
        }

        Long[] rIds = new Long[retries.size()];
        Short[] rStates = new Short[retries.size()];
        Integer[] rFails = new Integer[retries.size()];
        @Nullable Timestamp[] rFirstFailed = new @Nullable Timestamp[retries.size()];
        Timestamp[] rNextRuns = new Timestamp[retries.size()];
        for (int i = 0; i < retries.size(); i++) {
            RetryApply r = retries.get(i);
            rIds[i] = r.taskId();
            rStates[i] = r.nextState();
            rFails[i] = r.newFailures();
            rFirstFailed[i] = DbClock.toTimestamp(r.firstFailedAt());
            rNextRuns[i] = Timestamp.from(r.nextRun());
        }

        Timestamp tsNow = Timestamp.from(now);
        try (PreparedStatement ps = conn.prepareStatement(SQL_FAIL_APPLY_MIXED)) {
            int o = errors.bind(conn, ps);
            ps.setArray(o + 1, conn.createArrayOf("bigint", cIds));
            ps.setArray(o + 2, conn.createArrayOf("text", cErrs));
            ps.setTimestamp(o + 3, tsNow);
            ps.setArray(o + 4, conn.createArrayOf("bigint", dIds));
            ps.setArray(o + 5, conn.createArrayOf("int4", dFails));
            ps.setArray(o + 6, conn.createArrayOf("text", dErrs));
            ps.setTimestamp(o + 7, tsNow);
            ps.setArray(o + 8, conn.createArrayOf("bigint", rIds));
            ps.setArray(o + 9, conn.createArrayOf("int2", rStates));
            ps.setArray(o + 10, conn.createArrayOf("int4", rFails));
            ps.setArray(o + 11, conn.createArrayOf("timestamptz", rFirstFailed));
            ps.setArray(o + 12, conn.createArrayOf("timestamptz", rNextRuns));
            ps.executeUpdate();
        }
    }

    /**
     * Reschedules owned active tasks ({@code Decision.later}) in one statement, computing each
     * {@code run_at} server-side as {@code now() + clock offset + delayMicros[i]} so no separate
     * {@code SELECT now()} round trip is needed.
     */
    int laterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, long[] delayMicros)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = """
            WITH ctx AS (
                SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
            )
            UPDATE varde.run_queue q
            SET state               = CASE WHEN u.delay_us <= 0 THEN 0 ELSE 2 END,
                node_id             = NULL,
                run_at              = ctx.ts_now + (GREATEST(u.delay_us, 0) * interval '1 microsecond'),
                cancel_requested_at = NULL,
                progress            = NULL,
                progress_message    = NULL,
                progress_at         = NULL
            FROM ctx, unnest(?, ?, ?) AS u(id, claims, delay_us)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(delayMicros)));
            ps.setLong(5, nodeId);
            return ps.executeUpdate();
        }
    }

    /** Overflow-safe exponential backoff + jitter calculation in plain Java. */
    static long computeBackoffMs(short kind, @Nullable Long customRetryMs, int newFailures, TopicRetryRow policy) {
        if (customRetryMs != null) {
            return Math.min(MAX_CUSTOM_RETRY_DELAY_MS, Math.max(0L, customRetryMs));
        }
        if (kind == 1 && policy.retryInitialMs() <= 0) {
            // Uncounted failure on a zero-backoff policy (e.g. RetryPolicy.none().notCounting(...)):
            // fall back to standard backoff so transient errors never tight-spin at 0ms.
            int exp = Math.min(60, Math.max(0, newFailures));
            double raw = Math.min(300_000.0, 1000.0 * Math.pow(2.0, exp));
            double jitterMult = 1.0 + ((ThreadLocalRandom.current().nextDouble() * 2.0 - 1.0) * 0.2);
            return Math.max(100L, Math.min(300_000L, (long) (raw * jitterMult)));
        }

        int exp = Math.min(60, Math.max(0, newFailures - 1));
        double raw;
        if (policy.retryMultiplier() <= 1.0) {
            raw = (double) policy.retryInitialMs();
        } else if (exp > 0 && (exp * Math.log(policy.retryMultiplier())) > 40.0) {
            raw = (double) policy.retryMaxMs();
        } else {
            raw = (double) policy.retryInitialMs() * Math.pow(policy.retryMultiplier(), exp);
        }
        raw = Math.min((double) policy.retryMaxMs(), raw);
        if (policy.retryJitter() > 0.0) {
            double jitterMult = 1.0 + ((ThreadLocalRandom.current().nextDouble() * 2.0 - 1.0) * policy.retryJitter());
            raw = raw * jitterMult;
        }
        return Math.max(0L, Math.min(policy.retryMaxMs(), (long) raw));
    }

    private record FailItem(long taskId, int claimToken, short kind, @Nullable String error, @Nullable Long retryInMs) {}

    private record LockedFailRow(
        long taskId,
        int failures,
        @Nullable Instant firstFailedAt,
        boolean cancelRequested,
        TopicRetryRow policy,
        short topicId
    ) {}

    /** One failed attempt to append to {@code varde.task_attempt_error}. */
    private record ErrApply(long taskId, int attempt, short topicId, short kind, @Nullable String error) {}

    /** The failed attempts of one fail batch, bound as the leading parameters of {@link #ERR_CTES}. */
    private record AttemptErrors(List<ErrApply> items, Instant failedAt, long nodeId) {

        /** Binds the leading parameters of {@link #ERR_CTES} and returns the index of the last one bound. */
        int bind(Connection conn, PreparedStatement ps) throws SQLException {
            int n = items.size();
            Long[] ids = new Long[n];
            Integer[] attempts = new Integer[n];
            Short[] topics = new Short[n];
            Short[] kinds = new Short[n];
            @Nullable String[] errs = new @Nullable String[n];
            for (int i = 0; i < n; i++) {
                ErrApply e = items.get(i);
                ids[i] = e.taskId();
                attempts[i] = e.attempt();
                topics[i] = e.topicId();
                kinds[i] = e.kind();
                errs[i] = e.error();
            }
            ps.setArray(1, conn.createArrayOf("bigint", ids));
            ps.setArray(2, conn.createArrayOf("int4", attempts));
            ps.setArray(3, conn.createArrayOf("int2", topics));
            ps.setArray(4, conn.createArrayOf("int2", kinds));
            ps.setArray(5, conn.createArrayOf("text", errs));
            ps.setTimestamp(6, Timestamp.from(failedAt));
            ps.setLong(7, nodeId);
            return ERR_PARAMS;
        }
    }

    private record CancelApply(long taskId, @Nullable String error) {}

    private record DeadApply(long taskId, int newFailures, @Nullable String error) {}

    private record RetryApply(
        long taskId,
        short nextState,
        int newFailures,
        @Nullable Instant firstFailedAt,
        Instant nextRun
    ) {}

    record TopicRetryRow(
        long retryInitialMs,
        double retryMultiplier,
        long retryMaxMs,
        double retryJitter,
        int retryMaxAttempts,
        @Nullable Long retryBudgetMs
    ) {}
}
