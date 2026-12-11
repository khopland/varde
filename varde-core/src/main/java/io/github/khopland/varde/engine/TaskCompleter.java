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

    private int finishActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, short outcomeCode)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = """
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
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
            )
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
            )
            SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
                   d.topic_id, d.identifier, ?, d.claims, d.failures
            FROM del d
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            ps.setLong(4, clock.offsetMicros());
            ps.setShort(5, outcomeCode);
            return ps.executeUpdate();
        }
    }

    int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        String sql = """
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
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, u.reason
            )
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
            )
            SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
                   d.topic_id, d.identifier, 5, d.claims, d.failures, d.reason
            FROM del d
            """;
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
     * Single-RTT E1 {@code completeAndClaim} for FIFO topics: completes {@code doneTaskIds} (fenced on
     * {@code task_id, claims, node_id, state = 1}), checks node liveness + topic unpaused/ordering, and
     * only if all {@code expected} unique tasks were completed and the topic is unpaused FIFO, drains
     * cancel-requested rows and claims the next batch in the same statement.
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
        del AS (
            DELETE FROM varde.run_queue q
            USING uniq u
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
        ),
        del_stats AS (
            SELECT count(*)::int AS done_count FROM del
        ),
        cancelled AS (
            DELETE FROM varde.run_queue q
            WHERE q.task_id IN (
                SELECT q2.task_id
                FROM varde.run_queue q2
                WHERE (SELECT ds.done_count = ? FROM del_stats ds)
                  AND (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
                  AND q2.topic_id = ?
                  AND q2.state = 0
                  AND q2.cancel_requested_at IS NOT NULL
                ORDER BY q2.priority DESC, q2.task_id ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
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
        picked AS (
            SELECT q.ctid AS tid, q.task_id
            FROM varde.run_queue q
            WHERE (SELECT ds.done_count = ? FROM del_stats ds)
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
        """;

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
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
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
        """;

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        Set<Long> uniqueIds = new HashSet<>();
        for (long id : doneTaskIds) {
            uniqueIds.add(id);
        }
        int expected = uniqueIds.size();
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
            ps.setInt(8, expected);
            ps.setShort(9, topicId);
            ps.setInt(10, claimLimit);
            ps.setInt(11, expected);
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
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim || txNow == null) {
            return List.of();
        }
        if (ordering == 1) {
            claimer.recordOrderingHint(topicId, (short) 1);
            return claimer.claimSingular(conn, topicId, blockDl, nodeId, claimLimit, startShard, txNow);
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return rows;
    }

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
     * Fails a batch of active tasks (fenced by {@code task_id, claims, node_id, state = 1}),
     * locking in ascending {@code task_id} order to prevent cross-transaction deadlocks.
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
        Instant now = clock.txNow(conn);

        List<FailItem> items = new ArrayList<>(taskIds.length);
        for (int i = 0; i < taskIds.length; i++) {
            items.add(new FailItem(taskIds[i], claims[i], kinds[i], errors[i], retryInMs[i]));
        }
        items.sort(Comparator.comparingLong(FailItem::taskId));

        Map<Short, TopicRetryRow> topicCache = new HashMap<>();
        List<FailOutcome> outcomes = new ArrayList<>(items.size());

        for (FailItem item : items) {
            ActiveQueueRow q = lockActiveTask(conn, item.taskId(), item.claimToken(), nodeId);
            if (q == null) {
                continue;
            }

            // If cancel was requested while running and handler failed (not explicit dead-letter), honor cancellation
            if (q.cancelRequested() && item.kind() != 2) {
                deleteFromQueue(conn, q.taskId());
                insertCancelledOutcome(conn, q, now, item.error());
                outcomes.add(new FailOutcome(q.taskId(), false, null));
                continue;
            }

            TopicRetryRow policy = topicCache.get(q.topicId());
            if (policy == null) {
                policy = loadTopicRetry(conn, q.topicId());
                topicCache.put(q.topicId(), policy);
            }

            int newFailures = (item.kind() == 1) ? q.failures() : q.failures() + 1;
            Instant firstFailedAt = (item.kind() == 1)
                ? q.firstFailedAt()
                : (q.firstFailedAt() != null ? q.firstFailedAt() : now);

            boolean exhaustedAttempts = newFailures >= policy.retryMaxAttempts();
            boolean exhaustedBudget = policy.retryBudgetMs() != null
                && firstFailedAt != null
                && java.time.Duration.between(firstFailedAt, now).toMillis() >= policy.retryBudgetMs();
            boolean isDead = (item.kind() == 2) || (item.kind() == 0 && (exhaustedAttempts || exhaustedBudget));

            if (isDead) {
                moveToDeadLetter(conn, q, newFailures, now, item.error());
                deleteFromQueue(conn, q.taskId());
                outcomes.add(new FailOutcome(q.taskId(), true, null));
            } else {
                long delayMs = computeBackoffMs(item.kind(), item.retryInMs(), newFailures, policy);
                Instant nextRun = now.plusMillis(delayMs);
                short nextState = delayMs == 0 ? (short) 0 : (short) 2;
                scheduleRetry(conn, q.taskId(), nextState, newFailures, firstFailedAt, nextRun);
                outcomes.add(new FailOutcome(q.taskId(), false, nextRun));
            }
        }
        return outcomes;
    }

    int laterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, Instant[] runAts) throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        Timestamp[] ts = new Timestamp[runAts.length];
        for (int i = 0; i < runAts.length; i++) {
            ts[i] = Timestamp.from(runAts[i]);
        }
        String sql = """
            UPDATE varde.run_queue q
            SET state               = CASE WHEN u.run_at <= (now() + (?::bigint * interval '1 microsecond')) THEN 0 ELSE 2 END,
                node_id             = NULL,
                run_at              = u.run_at,
                cancel_requested_at = NULL,
                progress            = NULL,
                progress_message    = NULL,
                progress_at         = NULL
            FROM unnest(?, ?, ?) AS u(id, claims, run_at)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.node_id = ?
              AND q.state   = 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("timestamptz", ts));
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

    private static @Nullable ActiveQueueRow lockActiveTask(Connection conn, long taskId, int claimToken, long nodeId)
            throws SQLException {
        String sql = """
            SELECT task_id, created_at, topic_id, identifier, claims, failures, first_failed_at,
                   cancel_requested_at IS NOT NULL
            FROM varde.run_queue
            WHERE task_id = ? AND claims = ? AND node_id = ? AND state = 1
            FOR UPDATE
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            ps.setInt(2, claimToken);
            ps.setLong(3, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                Timestamp firstFailTs = rs.getTimestamp(7);
                return new ActiveQueueRow(
                    rs.getLong(1),
                    rs.getTimestamp(2).toInstant(),
                    rs.getShort(3),
                    rs.getString(4),
                    rs.getInt(5),
                    rs.getInt(6),
                    firstFailTs != null ? firstFailTs.toInstant() : null,
                    rs.getBoolean(8)
                );
            }
        }
    }

    private static TopicRetryRow loadTopicRetry(Connection conn, short topicId) throws SQLException {
        String sql = """
            SELECT retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
                   retry_max_attempts, retry_budget_ms
            FROM varde.topic
            WHERE id = ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new TopicRetryRow(
                    rs.getLong(1),
                    rs.getDouble(2),
                    rs.getLong(3),
                    rs.getDouble(4),
                    rs.getInt(5),
                    rs.getObject(6, Long.class)
                );
            }
        }
    }

    private static void deleteFromQueue(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            ps.executeUpdate();
        }
    }

    private static void insertCancelledOutcome(
        Connection conn,
        ActiveQueueRow q,
        Instant now,
        @Nullable String error
    ) throws SQLException {
        String sql = """
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
            ) VALUES (?, ?, ?, ?, ?, 2, ?, ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, q.taskId());
            ps.setTimestamp(2, Timestamp.from(q.createdAt()));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setShort(4, q.topicId());
            ps.setString(5, q.identifier());
            ps.setInt(6, q.claims());
            ps.setInt(7, q.failures());
            ps.setString(8, error);
            ps.executeUpdate();
        }
    }

    private static void moveToDeadLetter(
        Connection conn,
        ActiveQueueRow q,
        int newFailures,
        Instant now,
        @Nullable String error
    ) throws SQLException {
        String sql = """
            INSERT INTO varde.dead_letter (
                task_id, topic_id, identifier, claims, failures,
                created_at, dead_at, content_type, payload, headers, system_meta, last_error,
                parent_id, root_id
            )
            SELECT
                ?, ?, ?, ?, ?,
                ?, ?, b.content_type, b.payload, b.headers, b.system_meta, ?,
                b.parent_id, b.root_id
            FROM varde.task_body b
            WHERE b.created_at = ? AND b.id = ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, q.taskId());
            ps.setShort(2, q.topicId());
            ps.setString(3, q.identifier());
            ps.setInt(4, q.claims());
            ps.setInt(5, newFailures);
            ps.setTimestamp(6, Timestamp.from(q.createdAt()));
            ps.setTimestamp(7, Timestamp.from(now));
            ps.setString(8, error);
            ps.setTimestamp(9, Timestamp.from(q.createdAt()));
            ps.setLong(10, q.taskId());
            ps.executeUpdate();
        }
    }

    private static void scheduleRetry(
        Connection conn,
        long taskId,
        short nextState,
        int newFailures,
        @Nullable Instant firstFailedAt,
        Instant nextRun
    ) throws SQLException {
        String sql = """
            UPDATE varde.run_queue
            SET state               = ?,
                node_id             = NULL,
                failures            = ?,
                first_failed_at     = ?,
                run_at              = ?,
                cancel_requested_at = NULL,
                progress            = NULL,
                progress_message    = NULL,
                progress_at         = NULL
            WHERE task_id = ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, nextState);
            ps.setInt(2, newFailures);
            ps.setTimestamp(3, DbClock.toTimestamp(firstFailedAt));
            ps.setTimestamp(4, Timestamp.from(nextRun));
            ps.setLong(5, taskId);
            ps.executeUpdate();
        }
    }

    private record FailItem(long taskId, int claimToken, short kind, @Nullable String error, @Nullable Long retryInMs) {}

    private record ActiveQueueRow(
        long taskId,
        Instant createdAt,
        short topicId,
        String identifier,
        int claims,
        int failures,
        @Nullable Instant firstFailedAt,
        boolean cancelRequested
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
