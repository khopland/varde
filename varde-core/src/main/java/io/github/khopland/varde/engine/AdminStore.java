package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.PostgresProtocol.NewTask;
import io.github.khopland.varde.engine.PostgresProtocol.Replayed;
import io.github.khopland.varde.engine.PostgresProtocol.TopicEffect;

import org.jspecify.annotations.Nullable;

/**
 * Operator mutations (cancel, revive, discard, reschedule, drop) in plain Java + SQL (no PL/pgSQL functions).
 * Read-only inspection lives in {@link AdminQueries}.
 */
final class AdminStore {

    private static final String SQLSTATE_UNIQUE_VIOLATION = "23505";

    private final DbClock clock;
    private final BatchStore batches;

    AdminStore(DbClock clock, BatchStore batches) {
        this.clock = clock;
        this.batches = batches;
    }

    TopicEffect cancelTasks(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        // An active task that already has a cancel request is not re-selected, so a bulk loop terminates
        String targetSql = target.queueSql(conn, "NOT (q.state = 1 AND q.cancel_requested_at IS NOT NULL)", List.of(), params);
        String sql = Sql.load("admin/cancel_tasks").formatted(targetSql);
        params.add(ts);
        params.add(ts);
        return executeCancel(conn, sql, params);
    }

    /**
     * Runs {@code admin/cancel_tasks} with a {@code target} that has already been rendered, then completes the
     * batches whose last pending members it cancelled, on the same connection.
     */
    private TopicEffect executeCancel(Connection conn, String sql, List<Object> params) throws SQLException {
        int total = 0;
        Set<Integer> topics = new LinkedHashSet<>();
        Set<Long> ready = new LinkedHashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            AdminTarget.bind(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    topics.add(rs.getInt(1));
                    total += rs.getInt(2);
                    ready.addAll(Arrays.asList(TaskClaimer.readLongArray(rs, 3)));
                }
            }
        }
        if (!ready.isEmpty()) {
            topics.addAll(batches.completeReady(conn, ready));
        }
        return new TopicEffect(total, Collections.unmodifiableSet(topics));
    }

    /**
     * Cancels up to {@code limit} members of a batch: waiting ones are cancelled, running ones asked to stop. Returns
     * how many it affected; 0 once none is left to cancel.
     */
    TopicEffect cancelBatchMembers(Connection conn, long batchId, int limit) throws SQLException {
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        params.add(batchId);
        params.add(limit);
        String sql = Sql.load("admin/cancel_tasks").formatted(BatchStore.SQL_CANCEL_MEMBERS_TARGET);
        params.add(ts);
        params.add(ts);
        return executeCancel(conn, sql, params);
    }

    /**
     * Cancels every never-claimed waiting task ({@code claims = 0}, ready or scheduled) for one
     * identifier on one topic, recording each as {@code CANCELLED}. Claimed tasks, including ones
     * waiting to retry, are left alone, so no node's fencing token is ever invalidated.
     */
    int cancelPending(Connection conn, int topicId, String identifier) throws SQLException {
        return cancelPendingWithWoken(conn, topicId, identifier).affected();
    }

    PostgresProtocol.TopicEffect cancelPendingWithWoken(
        Connection conn, int topicId, String identifier
    ) throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = Sql.load("admin/cancel_pending");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            ps.setInt(2, topicId);
            ps.setString(3, identifier);
            ps.setInt(4, topicId);
            ps.setString(5, identifier);
            ps.setTimestamp(6, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                int cancelled = rs.getInt(1);
                Set<Integer> woken = batches.completeReady(conn, rs, 2);
                return new PostgresProtocol.TopicEffect(cancelled, woken);
            }
        }
    }

    /**
     * Revives dead letters as fresh ready tasks in one statement: each gets a new task id (assigned in ascending
     * original task-id order), {@code revived_from} in system metadata, and elevated priority 1 so it runs
     * ahead of tasks queued behind it.
     */
    TopicEffect reviveDeadLetters(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        String targetSql = target.deadLetterSql(conn, params);
        String sql = Sql.load("admin/revive_dead_letters").formatted(targetSql);
        params.add(ts);
        params.add(ts);
        return executeTopicEffect(conn, sql, params);
    }

    Optional<Long> reviveDeadLetterWithPayload(
        Connection conn,
        int topicId,
        long taskId,
        String contentType,
        byte @Nullable [] payload
    ) throws SQLException {
        Instant now = clock.txNow(conn);
        String deleteSql = Sql.load("admin/revive_edited_delete_dead");
        RevivedRow row;
        try (PreparedStatement ps = conn.prepareStatement(deleteSql)) {
            ps.setLong(1, taskId);
            ps.setInt(2, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                row = readRevivedRow(rs);
            }
        }
        String effectiveContentType = contentType != null ? contentType : row.contentType();
        long newId = insertEditedRevivedTask(conn, row, effectiveContentType, payload, now);
        return Optional.of(newId);
    }

    private static long insertEditedRevivedTask(
        Connection conn,
        RevivedRow row,
        String contentType,
        byte @Nullable [] payload,
        Instant now
    ) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        // Elevated priority (1) so revived dead letters run ahead of tasks queued behind them
        String insertQueue = Sql.load("admin/revive_edited_insert_queue");
        try (PreparedStatement ps = conn.prepareStatement(insertQueue)) {
            setNullableLong(ps, 1, row.batchId());
            ps.setTimestamp(2, ts);
            ps.setInt(3, row.topicId());
            ps.setString(4, row.identifier());
            ps.setTimestamp(5, ts);
            ps.setString(6, contentType);
            if (payload != null) {
                ps.setBytes(7, payload);
            } else {
                ps.setNull(7, Types.BINARY);
            }
            if (row.headersJson() != null) {
                ps.setString(8, row.headersJson());
            } else {
                ps.setNull(8, Types.VARCHAR);
            }
            if (row.systemMetaJson() != null) {
                ps.setString(9, row.systemMetaJson());
            } else {
                ps.setNull(9, Types.VARCHAR);
            }
            ps.setLong(10, row.taskId());
            setNullableLong(ps, 11, row.parentId());
            setNullableLong(ps, 12, row.rootId());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    TopicEffect discardDeadLetters(Connection conn, AdminTarget target) throws SQLException {
        return discardDeadLetters(conn, target, null, null);
    }

    TopicEffect discardDeadLetters(
        Connection conn, AdminTarget target, @Nullable String reason, @Nullable String discardedBy
    ) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        String targetSql = target.deadLetterSql(conn, params);
        String sql = Sql.load("admin/discard_dead_letters").formatted(targetSql);
        params.add(encodeDiscardAudit(reason, discardedBy));
        params.add(ts);
        return executeTopicEffect(conn, sql, params);
    }

    private static @Nullable String encodeDiscardAudit(@Nullable String reason, @Nullable String discardedBy) {
        String cleanReason = reason != null ? EngineSupport.formatReason(reason) : null;
        String cleanBy = discardedBy != null ? EngineSupport.formatReason(discardedBy) : null;
        if (cleanReason == null && cleanBy == null) {
            return null;
        }
        Map<String, String> meta = new LinkedHashMap<>(2);
        if (cleanReason != null) {
            meta.put("discard_reason", cleanReason);
        }
        if (cleanBy != null) {
            meta.put("discarded_by", cleanBy);
        }
        return HeadersJson.encode(meta);
    }

    TopicEffect runNow(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        String targetSql = target.queueSql(conn, "q.state = 2", List.of(), params);
        String sql = Sql.load("admin/run_now").formatted(targetSql);
        params.add(ts);
        return executeTopicEffect(conn, sql, params);
    }

    /**
     * Moves ready/scheduled tasks to run at {@code runAt} when it is in the future (they become scheduled). A
     * {@code runAt} at or before now is exactly {@link #runNow}: scheduled tasks become ready at now, ready tasks are
     * left as they are. Active tasks are never touched and {@code claims} (the fencing token) is kept, so a
     * concurrent claim either wins (the row is active and skipped here) or sees the new run time.
     */
    TopicEffect reschedule(Connection conn, AdminTarget target, Instant runAt) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        if (!runAt.isAfter(clock.txNow(conn))) {
            return runNow(conn, target);
        }
        Timestamp runTs = Timestamp.from(runAt);
        // Rows already scheduled at the target time are not re-selected, so a bulk loop terminates
        String eligible = "q.state IN (0, 2) AND (q.run_at <> ? OR q.state <> 2)";
        List<Object> params = new ArrayList<>();
        String targetSql = target.queueSql(conn, eligible, List.of(runTs), params);
        String sql = Sql.load("admin/reschedule").formatted(targetSql, eligible);
        params.add(runTs);
        params.add(runTs);
        return executeTopicEffect(conn, sql, params);
    }

    /**
     * Changes the priority of ready/scheduled tasks on FIFO topics. SINGULAR tasks are skipped: their per-key
     * claim order is {@code (priority DESC, task_id ASC)}, which the claim protocol (and {@code model/Shards.tla})
     * treats as fixed once pushed.
     */
    TopicEffect reprioritize(Connection conn, AdminTarget target, short priority) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        String eligible = Sql.load("admin/reprioritize_eligible");
        List<Object> params = new ArrayList<>();
        String targetSql = target.queueSql(conn, eligible, List.of(priority), params);
        String sql = Sql.load("admin/reprioritize").formatted(targetSql, eligible);
        params.add(priority);
        params.add(priority);
        return executeTopicEffect(conn, sql, params);
    }

    TopicEffect suspendTasks(Connection conn, AdminTarget target, @Nullable String reason) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        List<Object> params = new ArrayList<>();
        String targetSql = target.queueSql(conn, "q.state IN (0, 2)", List.of(), params);
        String sql = Sql.load("admin/suspend_tasks").formatted(targetSql);
        params.add(reason != null ? EngineSupport.formatReason(reason) : null);
        return executeTopicEffect(conn, sql, params);
    }

    TopicEffect resumeSuspended(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Savepoint savepoint = conn.getAutoCommit() ? null : conn.setSavepoint();
        TopicEffect resumed;
        try {
            resumed = resumeSuspended(conn, target, true);
        } catch (SQLException e) {
            if (!SQLSTATE_UNIQUE_VIOLATION.equals(e.getSQLState())) {
                throw e;
            }
            // A COALESCE push for one of the keys committed meanwhile: without merging nothing can conflict
            if (savepoint != null) {
                conn.rollback(savepoint);
            }
            resumed = resumeSuspended(conn, target, false);
        }
        if (savepoint != null) {
            conn.releaseSavepoint(savepoint);
        }
        return resumed;
    }

    private TopicEffect resumeSuspended(Connection conn, AdminTarget target, boolean keepCoalescable)
            throws SQLException {
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        String targetSql = target.queueSql(conn, "q.state = 3", List.of(), params);
        String sql = Sql.load("admin/resume_suspended").formatted(targetSql);
        params.add(ts);
        params.add(keepCoalescable);
        return executeTopicEffect(conn, sql, params);
    }

    boolean pauseTopic(Connection conn, int topicId) throws SQLException {
        return pauseTopic(conn, topicId, null, null);
    }

    boolean pauseTopic(Connection conn, int topicId, @Nullable String reason, @Nullable String pausedBy)
            throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = "UPDATE varde.topic SET paused_at = ?, paused_reason = ?, paused_by = ? WHERE id = ? AND paused_at IS NULL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(now));
            if (reason != null) {
                ps.setString(2, EngineSupport.formatReason(reason));
            } else {
                ps.setNull(2, Types.VARCHAR);
            }
            if (pausedBy != null) {
                ps.setString(3, EngineSupport.formatReason(pausedBy));
            } else {
                ps.setNull(3, Types.VARCHAR);
            }
            ps.setInt(4, topicId);
            return ps.executeUpdate() > 0;
        }
    }

    boolean resumeTopic(Connection conn, int topicId) throws SQLException {
        String sql = "UPDATE varde.topic SET paused_at = NULL, paused_reason = NULL, paused_by = NULL WHERE id = ? AND paused_at IS NOT NULL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            return ps.executeUpdate() > 0;
        }
    }

    private static final String SQL_UPSERT_RATE_LIMIT = """
        INSERT INTO varde.topic_rate_limit (topic_name, permits, per_ms, burst, updated_at, updated_by, revision)
        VALUES (?, ?, ?, ?, ?, ?, 1)
        ON CONFLICT (topic_name) DO UPDATE
           SET permits = EXCLUDED.permits,
               per_ms = EXCLUDED.per_ms,
               burst = EXCLUDED.burst,
               updated_at = EXCLUDED.updated_at,
               updated_by = EXCLUDED.updated_by,
               revision = varde.topic_rate_limit.revision + 1
        RETURNING topic_name, permits, per_ms, burst, updated_at, updated_by, revision
        """;

    private static final String SQL_CREATE_RATE_LIMIT = """
        INSERT INTO varde.topic_rate_limit (topic_name, permits, per_ms, burst, updated_at, updated_by, revision)
        VALUES (?, ?, ?, ?, ?, ?, 1)
        ON CONFLICT (topic_name) DO NOTHING
        RETURNING topic_name, permits, per_ms, burst, updated_at, updated_by, revision
        """;

    VardeAdmin.RateLimitOverride setRateLimit(
        Connection conn,
        String topic,
        int permits,
        java.time.Duration per,
        int burst
    ) throws SQLException {
        return setRateLimit(conn, topic, permits, per, burst, null, null);
    }

    VardeAdmin.RateLimitOverride setRateLimit(
        Connection conn,
        String topic,
        int permits,
        java.time.Duration per,
        int burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) throws SQLException {
        if (expectedRevision != null) {
            long currentRevision = 0L;
            try (PreparedStatement check = conn.prepareStatement(
                "SELECT revision FROM varde.topic_rate_limit WHERE topic_name = ? FOR UPDATE")) {
                check.setString(1, topic);
                try (ResultSet rs = check.executeQuery()) {
                    if (rs.next()) {
                        currentRevision = rs.getLong(1);
                    }
                }
            }
            if (currentRevision != expectedRevision) {
                throw new VardeAdmin.RateLimitConflictException(
                    "Rate limit for topic '" + topic + "' has revision " + currentRevision
                        + ", expected " + expectedRevision);
            }
        }
        Instant now = clock.txNow(conn);
        // Expecting no override: the FOR UPDATE above locks nothing when no row exists, so a concurrent create
        // must lose on the unique key here instead of overwriting the winner.
        boolean createOnly = expectedRevision != null && expectedRevision == 0L;
        String sql = createOnly ? SQL_CREATE_RATE_LIMIT : SQL_UPSERT_RATE_LIMIT;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, topic);
            ps.setInt(2, permits);
            ps.setLong(3, per.toMillis());
            ps.setInt(4, burst);
            ps.setTimestamp(5, Timestamp.from(now));
            if (updatedBy != null) {
                ps.setString(6, EngineSupport.formatReason(updatedBy));
            } else {
                ps.setNull(6, Types.VARCHAR);
            }
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new VardeAdmin.RateLimitConflictException(
                        "Rate limit for topic '" + topic + "' was created concurrently, expected none");
                }
                return new VardeAdmin.RateLimitOverride(
                    rs.getString(1),
                    rs.getInt(2),
                    java.time.Duration.ofMillis(rs.getLong(3)),
                    rs.getInt(4),
                    rs.getTimestamp(5).toInstant(),
                    rs.getString(6),
                    rs.getLong(7)
                );
            }
        }
    }

    boolean clearRateLimit(Connection conn, String topic) throws SQLException {
        return clearRateLimit(conn, topic, null);
    }

    boolean clearRateLimit(Connection conn, String topic, @Nullable Long expectedRevision) throws SQLException {
        if (expectedRevision != null) {
            try (PreparedStatement check = conn.prepareStatement(
                "SELECT revision FROM varde.topic_rate_limit WHERE topic_name = ? FOR UPDATE")) {
                check.setString(1, topic);
                try (ResultSet rs = check.executeQuery()) {
                    if (!rs.next()) {
                        return false;
                    }
                    long currentRevision = rs.getLong(1);
                    if (currentRevision != expectedRevision) {
                        throw new VardeAdmin.RateLimitConflictException(
                            "Rate limit for topic '" + topic + "' has revision " + currentRevision
                                + ", expected " + expectedRevision);
                    }
                }
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(
            "DELETE FROM varde.topic_rate_limit WHERE topic_name = ?")) {
            ps.setString(1, topic);
            return ps.executeUpdate() > 0;
        }
    }

    /**
     * Phase one of topic deletion: locks the topic row, refuses while the topic still has queue rows or a
     * {@code varde.schedule} targets it, then deletes its dead letters (with their task bodies) and the topic row.
     * Returns empty when no topic has this name.
     */
    Optional<DroppedTopic> dropTopic(Connection conn, String name) throws SQLException {
        int topicId;
        try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ? FOR UPDATE")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                topicId = rs.getInt(1);
            }
        }

        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT EXISTS(SELECT 1 FROM varde.run_queue WHERE topic_id = ?)")) {
            ps.setInt(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (rs.getBoolean(1)) {
                    throw new VardeAdmin.TopicInUseException("Topic '" + name
                        + "' still has ready, scheduled or active tasks; cancel them or let them finish before deleting the topic");
                }
            }
        }

        try (PreparedStatement ps = conn.prepareStatement(Sql.load("admin/drop_topic_running_batches"))) {
            ps.setInt(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (rs.getBoolean(1)) {
                    throw new VardeAdmin.TopicInUseException("Topic '" + name
                        + "' receives the onComplete task of a batch that has not completed; seal and finish or "
                        + "cancel the batch before deleting the topic");
                }
            }
        }

        List<String> schedules = schedulesTargeting(conn, name);
        if (!schedules.isEmpty()) {
            throw new VardeAdmin.TopicInUseException("Topic '" + name
                + "' is the target of recurring schedule(s) " + schedules
                + "; delete them before deleting the topic");
        }

        // Delete all dead letters for the topic in one statement.
        String deleteDeadSql = Sql.load("admin/drop_topic_delete_dead");
        long deadLetters;
        try (PreparedStatement ps = conn.prepareStatement(deleteDeadSql)) {
            ps.setInt(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                deadLetters = rs.getLong(1);
            }
        }

        try (PreparedStatement ps = conn.prepareStatement(Sql.load("admin/drop_topic_delete_dedup_windows"))) {
            ps.setInt(1, topicId);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.topic WHERE id = ?")) {
            ps.setInt(1, topicId);
            ps.executeUpdate();
        }
        // Rate-limit rows are keyed by topic name, not id: leave none behind for a later topic of the same name
        try (PreparedStatement ps = conn.prepareStatement(Sql.load("admin/drop_topic_delete_rate_limit"))) {
            ps.setString(1, name);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(Sql.load("admin/drop_topic_delete_rate_limit_buckets"))) {
            ps.setString(1, name);
            ps.setString(2, name);
            ps.executeUpdate();
        }
        return Optional.of(new DroppedTopic(topicId, deadLetters));
    }

    /** Names of {@code varde-recurring} schedules targeting a topic; empty when that module's table is absent. */
    private static List<String> schedulesTargeting(Connection conn, String topicName) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT to_regclass('varde.schedule') IS NOT NULL");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return List.of();
            }
        }
        List<String> names = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT name FROM varde.schedule WHERE topic_name = ? ORDER BY name LIMIT 10")) {
            ps.setString(1, topicName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
            }
        }
        return names;
    }

    /**
     * Phase two of topic deletion: deletes up to {@code limit} outcomes of an already-dropped topic id, with the
     * task bodies they point to. Walks {@code task_outcome_topic_idx}. Returns the number of outcomes deleted.
     */
    int purgeDroppedTopicOutcomes(Connection conn, int topicId, int limit) throws SQLException {
        String sql = Sql.load("admin/purge_dropped_topic_outcomes");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    /**
     * Phase two of topic deletion: deletes up to {@code limit} attempt-error rows of an already-dropped topic id.
     * Runs outside the {@code varde.topic FOR UPDATE} lock in bounded batches.
     */
    int purgeDroppedTopicAttemptErrors(Connection conn, int topicId, int limit) throws SQLException {
        String sql = """
            WITH victim AS (
                SELECT task_id, attempt
                FROM varde.task_attempt_error
                WHERE topic_id = ?
                LIMIT ?
            )
            DELETE FROM varde.task_attempt_error e
            USING victim v
            WHERE e.task_id = v.task_id AND e.attempt = v.attempt
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    record DroppedTopic(int topicId, long deadLetters) {}

    Optional<NewTask> replayOutcome(Connection conn, long taskId, Instant completedAt) throws SQLException {
        List<Object> params = new ArrayList<>();
        params.add(taskId);
        params.add(Timestamp.from(completedAt));
        List<Replayed> replayed = replay(conn, """
            SELECT o.task_id, o.topic_id, o.identifier, o.content_type, o.payload,
                   o.headers, o.system_meta, o.root_id
            FROM varde.task_outcome o
            WHERE o.task_id = ? AND o.completed_at = ?""", params);
        return replayed.isEmpty()
            ? Optional.empty()
            : Optional.of(new NewTask(replayed.getFirst().newTaskId(), replayed.getFirst().topicId()));
    }

    Optional<NewTask> replayOutcome(Connection conn, long taskId) throws SQLException {
        List<Object> params = new ArrayList<>();
        params.add(taskId);
        List<Replayed> replayed = replay(conn, """
            SELECT o.task_id, o.topic_id, o.identifier, o.content_type, o.payload,
                   o.headers, o.system_meta, o.root_id
            FROM varde.task_outcome o
            WHERE o.task_id = ?""", params);
        return replayed.isEmpty()
            ? Optional.empty()
            : Optional.of(new NewTask(replayed.getFirst().newTaskId(), replayed.getFirst().topicId()));
    }

    List<Replayed> replayOutcomes(Connection conn, AdminTarget target) throws SQLException {
        List<Object> params = new ArrayList<>();
        String targetSql = target.outcomeSql(params);
        return replay(conn, targetSql, params);
    }

    /**
     * Re-pushes finished tasks from their retained {@code task_outcome} in one statement: each gets a new task id (in
     * ascending original task-id order) with {@code parent_id} = the original, {@code root_id} kept or set to the
     * original, and {@code replayed_from} in its system metadata.
     */
    private List<Replayed> replay(Connection conn, String targetSql, List<Object> params) throws SQLException {
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        String sql = Sql.load("admin/replay").formatted(targetSql);
        List<Object> all = new ArrayList<>(params);
        all.add(ts);
        all.add(ts);
        List<Replayed> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            AdminTarget.bind(ps, all);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new Replayed(rs.getLong(1), rs.getLong(2), rs.getInt(3)));
                }
            }
        }
        return out;
    }

    private static TopicEffect executeTopicEffect(Connection conn, String sql, List<Object> params) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            AdminTarget.bind(ps, params);
            return readTopicEffect(ps);
        }
    }

    private static TopicEffect readTopicEffect(PreparedStatement ps) throws SQLException {
        int total = 0;
        Set<Integer> topics = new LinkedHashSet<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                topics.add(rs.getInt(1));
                total += rs.getInt(2);
            }
        }
        return new TopicEffect(total, Collections.unmodifiableSet(topics));
    }

    private static RevivedRow readRevivedRow(ResultSet rs) throws SQLException {
        long rawParent = rs.getLong(8);
        Long parentId = rs.wasNull() ? null : rawParent;
        long rawRoot = rs.getLong(9);
        Long rootId = rs.wasNull() ? null : rawRoot;
        long rawBatch = rs.getLong(10);
        Long batchId = rs.wasNull() ? null : rawBatch;
        return new RevivedRow(
            rs.getLong(1),
            rs.getInt(2),
            rs.getString(3),
            rs.getString(4),
            rs.getBytes(5),
            rs.getString(6),
            rs.getString(7),
            parentId,
            rootId,
            batchId
        );
    }

    private static void setNullableLong(PreparedStatement ps, int idx, @Nullable Long value) throws SQLException {
        if (value != null) {
            ps.setLong(idx, value);
        } else {
            ps.setNull(idx, Types.BIGINT);
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    private record RevivedRow(
        long taskId,
        int topicId,
        String identifier,
        String contentType,
        byte @Nullable [] payload,
        @Nullable String headersJson,
        @Nullable String systemMetaJson,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Long batchId
    ) {}
}
