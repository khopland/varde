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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

import io.github.khopland.varde.engine.PostgresProtocol.FailOutcome;

import org.jspecify.annotations.Nullable;

/**
 * Fails or defers ({@code later}) a batch of active tasks. Failing takes two round trips: RTT 1 locks the rows
 * and loads each topic's retry policy,
 * RTT 2 applies retries, dead letters and honored cancels in one statement (zero PL/pgSQL).
 */
final class TaskFailer {

    private static final long MAX_CUSTOM_RETRY_DELAY_MS = 315_360_000_000L; // 10 years

    private final DbClock clock;

    TaskFailer(DbClock clock) {
        this.clock = clock;
    }

    /**
     * RTT 1 of batched {@code failBatch}: locks all matching active tasks in strictly ascending
     * {@code task_id} order ({@code FOR UPDATE OF q}, deadlock-free) and joins {@code varde.topic}
     * retry policies + DB transaction timestamp in one shot.
     */
    static final String SQL_FAIL_LOCK_AND_LOAD_POLICY = Sql.load("fail/fail_lock_and_load_policy");
    private static final HotPlan.Pinned FAIL_LOCK_AND_LOAD_POLICY = HotPlan.pin(SQL_FAIL_LOCK_AND_LOAD_POLICY);

    /**
     * Leading CTEs shared by every RTT-2 apply statement that records failures: appends one
     * {@code varde.task_attempt_error} row per failed attempt and trims that task's history to the latest
     * {@value #ATTEMPT_ERROR_CAP} attempts. Binds 7 parameters first: failed_at, node_id, then the
     * (id, attempt, topic_id, kind, error) arrays.
     */
    private static final String ERR_CTES = Sql.load("fail/err_ctes").formatted(TaskFailer.ATTEMPT_ERROR_CAP);

    /** Most recent failed attempts kept per task in {@code varde.task_attempt_error}. */
    static final int ATTEMPT_ERROR_CAP = 20;

    /** Number of parameters {@link #ERR_CTES} binds ahead of each apply statement's own parameters. */
    static final int ERR_PARAMS = 7;

    /** RTT 2 fast path for retry-only fail batches. */
    static final String SQL_FAIL_APPLY_RETRIES = "WITH " + ERR_CTES + Sql.load("fail/fail_apply_retries");

    /** RTT 2 fast path for dead-letter-only fail batches. */
    static final String SQL_FAIL_APPLY_DEAD_LETTERS = "WITH " + ERR_CTES + Sql.load("fail/fail_apply_dead_letters");

    /** RTT 2 fast path for cancel-honored-only fail batches. */
    static final String SQL_FAIL_APPLY_CANCELS = Sql.load("fail/fail_apply_cancels");

    /** RTT 2 combined CTE for mixed fail batches (retries + dead letters + cancel-honored in 1 RTT). */
    static final String SQL_FAIL_APPLY_MIXED = "WITH " + ERR_CTES + Sql.load("fail/fail_apply_mixed");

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
        try (PreparedStatement ps = HotPlan.prepare(conn, FAIL_LOCK_AND_LOAD_POLICY)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", idArr));
            ps.setArray(3, conn.createArrayOf("int4", claimArr));
            ps.setLong(4, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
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
                outcomes.add(new FailOutcome(q.taskId(), false, true, null));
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
                outcomes.add(new FailOutcome(q.taskId(), true, false, null));
            } else {
                long delayMs = computeBackoffMs(item.kind(), item.retryInMs(), newFailures, policy);
                Instant nextRun = now.plusMillis(delayMs);
                short nextState = delayMs == 0 ? (short) 0 : (short) 2;
                retries.add(new RetryApply(q.taskId(), nextState, newFailures, firstFailedAt, nextRun));
                outcomes.add(new FailOutcome(q.taskId(), false, false, nextRun));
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
     * {@code SELECT now()} round trip is needed. Tasks with a pending cancel request are cancelled instead.
     */
    Moved laterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, long[] delayMicros)
            throws SQLException {
        if (taskIds.length == 0) {
            return Moved.NONE;
        }
        String sql = Sql.load("fail/later_batch");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(delayMicros)));
            ps.setLong(5, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                return Moved.read(rs);
            }
        }
    }

    /**
     * Parks owned active tasks ({@code Decision.suspend}) in state {@code 3} with an optional reason.
     * Tasks with a pending cancel request are cancelled directly into {@code task_outcome}.
     */
    Moved suspendBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        if (taskIds.length == 0) {
            return Moved.NONE;
        }
        String sql = Sql.load("fail/suspend_batch");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("text", reasons));
            ps.setLong(5, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                return Moved.read(rs);
            }
        }
    }

    /**
     * Which of the given tasks were still owned: the ids moved as decided ({@code applied}) and the ids
     * cancelled instead because a cancel request was pending. A task in neither set was fenced.
     */
    record Moved(Set<Long> applied, Set<Long> cancelled) {
        static final Moved NONE = new Moved(Set.of(), Set.of());

        int count() {
            return applied.size() + cancelled.size();
        }

        private static Moved read(ResultSet rs) throws SQLException {
            rs.next();
            return new Moved(PostgresProtocol.readIdSet(rs, 1), PostgresProtocol.readIdSet(rs, 2));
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
