package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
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

    private final DbClock clock;

    AdminStore(DbClock clock) {
        this.clock = clock;
    }

    TopicEffect cancelTasks(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        // An active task that already has a cancel request is not re-selected, so a bulk loop terminates
        String targetSql = target.queueSql(conn, "NOT (q.state = 1 AND q.cancel_requested_at IS NOT NULL)", List.of(), params);
        String sql = Sql.load("admin/cancel_tasks").formatted(targetSql, BatchSql.track("del", BatchSql.CANCELLED));
        params.add(ts);
        params.add(ts);
        return executeTopicEffect(conn, sql, params);
    }

    /**
     * Cancels every never-claimed waiting task ({@code claims = 0}, ready or scheduled) for one
     * identifier on one topic, recording each as {@code CANCELLED}. Claimed tasks, including ones
     * waiting to retry, are left alone, so no node's fencing token is ever invalidated.
     */
    int cancelPending(Connection conn, short topicId, String identifier) throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = Sql.load("admin/cancel_pending").formatted(BatchSql.track("del", BatchSql.CANCELLED));
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setString(2, identifier);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    /**
     * Revives dead letters as fresh ready tasks in one statement: each gets a new task id (assigned in ascending
     * original task-id order), a new {@code task_body} with {@code revived_from}, and elevated priority 1 so it runs
     * ahead of tasks queued behind it.
     */
    TopicEffect reviveDeadLetters(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        String targetSql = target.deadLetterSql(conn, params);
        String sql = Sql.load("admin/revive_dead_letters").formatted(targetSql, BatchSql.deadLetterMoved("del", true));
        params.add(ts);
        params.add(ts);
        params.add(ts);
        return executeTopicEffect(conn, sql, params);
    }

    Optional<Long> reviveDeadLetterWithPayload(
        Connection conn,
        short topicId,
        long taskId,
        String contentType,
        byte @Nullable [] payload
    ) throws SQLException {
        Instant now = clock.txNow(conn);
        String deleteSql = Sql.load("admin/revive_edited_delete_dead").formatted(BatchSql.deadLetterMoved("del", true));
        RevivedRow row;
        try (PreparedStatement ps = conn.prepareStatement(deleteSql)) {
            ps.setLong(1, taskId);
            ps.setShort(2, topicId);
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
        long newId;
        try (PreparedStatement ps = conn.prepareStatement("SELECT nextval('varde.task_id_seq')");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            newId = rs.getLong(1);
        }

        String insertBody = Sql.load("admin/revive_edited_insert_body");
        Timestamp ts = Timestamp.from(now);
        try (PreparedStatement ps = conn.prepareStatement(insertBody)) {
            ps.setLong(1, newId);
            ps.setTimestamp(2, ts);
            ps.setShort(3, row.topicId());
            ps.setString(4, row.identifier());
            ps.setString(5, contentType);
            if (payload != null) {
                ps.setBytes(6, payload);
            } else {
                ps.setNull(6, Types.BINARY);
            }
            ps.setString(7, row.headersJson());
            ps.setString(8, row.systemMetaJson());
            ps.setLong(9, row.taskId());
            setNullableLong(ps, 10, row.parentId());
            setNullableLong(ps, 11, row.rootId());
            ps.executeUpdate();
        }

        // Elevated priority (1) so revived dead letters run ahead of tasks queued behind them
        String insertQueue = Sql.load("admin/revive_edited_insert_queue");
        try (PreparedStatement ps = conn.prepareStatement(insertQueue)) {
            ps.setLong(1, newId);
            ps.setTimestamp(2, ts);
            ps.setShort(3, row.topicId());
            ps.setShort(4, row.topicId());
            ps.setString(5, row.identifier());
            ps.setString(6, row.identifier());
            ps.setTimestamp(7, ts);
            setNullableLong(ps, 8, row.batchId());
            ps.executeUpdate();
        }
        return newId;
    }

    TopicEffect discardDeadLetters(Connection conn, AdminTarget target) throws SQLException {
        if (target.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        List<Object> params = new ArrayList<>();
        String targetSql = target.deadLetterSql(conn, params);
        String sql = Sql.load("admin/discard_dead_letters").formatted(targetSql, BatchSql.deadLetterMoved("del", false));
        params.add(ts);
        return executeTopicEffect(conn, sql, params);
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

    boolean pauseTopic(Connection conn, short topicId) throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = "UPDATE varde.topic SET paused_at = ? WHERE id = ? AND paused_at IS NULL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setShort(2, topicId);
            return ps.executeUpdate() > 0;
        }
    }

    boolean resumeTopic(Connection conn, short topicId) throws SQLException {
        String sql = "UPDATE varde.topic SET paused_at = NULL WHERE id = ? AND paused_at IS NOT NULL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            return ps.executeUpdate() > 0;
        }
    }

    VardeAdmin.RateLimitOverride setRateLimit(
        Connection conn,
        String topic,
        int permits,
        java.time.Duration per,
        int burst
    ) throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = """
            INSERT INTO varde.topic_rate_limit (topic_name, permits, per_ms, burst, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (topic_name) DO UPDATE
               SET permits = EXCLUDED.permits,
                   per_ms = EXCLUDED.per_ms,
                   burst = EXCLUDED.burst,
                   updated_at = EXCLUDED.updated_at
            RETURNING topic_name, permits, per_ms, burst, updated_at
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, topic);
            ps.setInt(2, permits);
            ps.setLong(3, per.toMillis());
            ps.setInt(4, burst);
            ps.setTimestamp(5, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new VardeAdmin.RateLimitOverride(
                    rs.getString(1),
                    rs.getInt(2),
                    java.time.Duration.ofMillis(rs.getLong(3)),
                    rs.getInt(4),
                    rs.getTimestamp(5).toInstant()
                );
            }
        }
    }

    boolean clearRateLimit(Connection conn, String topic) throws SQLException {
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
        short topicId;
        try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ? FOR UPDATE")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                topicId = rs.getShort(1);
            }
        }

        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT EXISTS(SELECT 1 FROM varde.run_queue WHERE topic_id = ?)")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (rs.getBoolean(1)) {
                    throw new VardeAdmin.TopicInUseException("Topic '" + name
                        + "' still has ready, scheduled or active tasks; cancel them or let them finish before deleting the topic");
                }
            }
        }

        List<String> schedules = schedulesTargeting(conn, name);
        if (!schedules.isEmpty()) {
            throw new VardeAdmin.TopicInUseException("Topic '" + name
                + "' is the target of recurring schedule(s) " + schedules
                + "; delete them before deleting the topic");
        }

        // Dead letters carry their own payload copy; their original task_body rows go in the same statement.
        String deleteDeadSql = Sql.load("admin/drop_topic_delete_dead");
        long deadLetters;
        try (PreparedStatement ps = conn.prepareStatement(deleteDeadSql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                deadLetters = rs.getLong(1);
            }
        }

        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.topic WHERE id = ?")) {
            ps.setShort(1, topicId);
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
    int purgeDroppedTopicOutcomes(Connection conn, short topicId, int limit) throws SQLException {
        String sql = Sql.load("admin/purge_dropped_topic_outcomes");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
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
    int purgeDroppedTopicAttemptErrors(Connection conn, short topicId, int limit) throws SQLException {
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
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    record DroppedTopic(short topicId, long deadLetters) {}

    Optional<NewTask> replayOutcome(Connection conn, long taskId, Instant completedAt) throws SQLException {
        List<Object> params = new ArrayList<>();
        params.add(taskId);
        params.add(Timestamp.from(completedAt));
        List<Replayed> replayed = replay(conn, """
            SELECT o.task_id, o.topic_id, o.identifier, b.content_type, b.payload,
                   b.headers, b.system_meta, b.root_id
            FROM varde.task_outcome o
            JOIN varde.task_body b ON b.created_at = o.created_at AND b.id = o.task_id
            WHERE o.task_id = ? AND o.completed_at = ?""", params);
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
     * Re-pushes finished tasks from their retained {@code task_body} in one statement: each gets a new task id (in
     * ascending original task-id order) with {@code parent_id} = the original, {@code root_id} kept or set to the
     * original, and {@code replayed_from} in its system metadata.
     */
    private List<Replayed> replay(Connection conn, String targetSql, List<Object> params) throws SQLException {
        Timestamp ts = Timestamp.from(clock.txNow(conn));
        String sql = Sql.load("admin/replay").formatted(targetSql);
        List<Object> all = new ArrayList<>(params);
        all.add(ts);
        all.add(ts);
        all.add(ts);
        List<Replayed> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            AdminTarget.bind(ps, all);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new Replayed(rs.getLong(1), rs.getLong(2), rs.getShort(3)));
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
        Set<Short> topics = new LinkedHashSet<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                topics.add(rs.getShort(1));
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
        String headers = rs.getString(6);
        String systemMeta = rs.getString(7);
        return new RevivedRow(
            rs.getLong(1),
            rs.getShort(2),
            rs.getString(3),
            rs.getString(4),
            rs.getBytes(5),
            headers != null ? headers : "{}",
            systemMeta != null ? systemMeta : "{}",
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
        short topicId,
        String identifier,
        String contentType,
        byte @Nullable [] payload,
        String headersJson,
        String systemMetaJson,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Long batchId
    ) {}
}
