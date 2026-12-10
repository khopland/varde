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
        if (expected > 0) {
            int done = completeBatch(conn, nodeId, doneTaskIds, doneClaims);
            if (done < expected) {
                throw new SQLException(
                    "Fenced completion: expected " + expected + ", completed " + done,
                    PostgresProtocol.SQLSTATE_FENCED
                );
            }
        }
        return claimer.claim(conn, topicId, nodeId, claimLimit, startShard);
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
