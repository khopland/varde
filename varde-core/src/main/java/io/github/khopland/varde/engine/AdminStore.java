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
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.PostgresProtocol.NewTask;
import io.github.khopland.varde.engine.PostgresProtocol.NextScheduled;
import io.github.khopland.varde.engine.PostgresProtocol.Replayed;
import io.github.khopland.varde.engine.PostgresProtocol.TopicEffect;

import org.jspecify.annotations.Nullable;

/**
 * Operator mutations and inspection queries in plain Java + SQL (no PL/pgSQL functions).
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
        String sql = """
            WITH target AS (%s),
            del AS (
                DELETE FROM varde.run_queue q
                WHERE q.task_id IN (SELECT task_id FROM target) AND q.state IN (0, 2)
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
            ),
            ins AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                )
                SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures
                FROM del d
                RETURNING topic_id AS tid
            ),
            %s,
            marked AS (
                UPDATE varde.run_queue q
                SET cancel_requested_at = COALESCE(q.cancel_requested_at, ?)
                WHERE q.task_id IN (SELECT task_id FROM target) AND q.state = 1
                RETURNING q.topic_id AS tid
            )
            SELECT u.tid, count(*)::int
            FROM (SELECT tid FROM ins UNION ALL SELECT tid FROM marked) u
            GROUP BY u.tid
            """.formatted(targetSql, BatchSql.track("del", BatchSql.CANCELLED));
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
        String sql = """
            WITH del AS (
                DELETE FROM varde.run_queue q
                WHERE q.topic_id = ? AND q.identifier = ? AND q.claims = 0 AND q.state IN (0, 2)
                RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
            ),
            ins AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                )
                SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures
                FROM del d
                RETURNING 1
            ),
            %s
            SELECT count(*)::int FROM ins
            """.formatted(BatchSql.track("del", BatchSql.CANCELLED));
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
        String sql = """
            WITH target AS (%s),
            del AS (
                DELETE FROM varde.dead_letter d
                WHERE d.task_id IN (SELECT task_id FROM target)
                RETURNING d.task_id, d.topic_id, d.identifier, d.content_type, d.payload, d.headers, d.system_meta,
                          d.parent_id, d.root_id, d.batch_id
            ),
            %s,
            src AS MATERIALIZED (
                SELECT s.*, nextval('varde.task_id_seq') AS new_id
                FROM (SELECT * FROM del ORDER BY task_id ASC) s
            ),
            body AS (
                INSERT INTO varde.task_body (
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                    parent_id, root_id
                )
                SELECT s.new_id, ?, s.topic_id, s.identifier, s.content_type, s.payload,
                       COALESCE(s.headers, '{}'::jsonb),
                       COALESCE(s.system_meta, '{}'::jsonb) || jsonb_build_object('revived_from', s.task_id),
                       s.parent_id, s.root_id
                FROM src s
            ),
            rq AS (
                INSERT INTO varde.run_queue (
                    task_id, created_at, topic_id, lane_shard, identifier,
                    dedup_key, coalescable, state, priority, run_at, batch_id
                )
                SELECT s.new_id, ?, s.topic_id,
                       CASE WHEN COALESCE(t.ordering, 0) = 1 THEN (hashtext(s.identifier) & 63)::smallint END,
                       s.identifier, NULL, false, 0, 1, ?, s.batch_id
                FROM src s
                LEFT JOIN varde.topic t ON t.id = s.topic_id
            )
            SELECT s.topic_id, count(*)::int FROM src s GROUP BY s.topic_id
            """.formatted(targetSql, BatchSql.deadLetterMoved("del", true));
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
        String deleteSql = """
            WITH del AS (
                DELETE FROM varde.dead_letter d
                WHERE d.task_id = ? AND d.topic_id = ?
                RETURNING task_id, topic_id, identifier, content_type, payload, headers, system_meta, parent_id,
                          root_id, batch_id
            ),
            %s
            SELECT * FROM del
            """.formatted(BatchSql.deadLetterMoved("del", true));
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

        String insertBody = """
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            ) VALUES (
                ?, ?, ?, ?, ?, ?, CAST(? AS jsonb),
                CAST(? AS jsonb) || jsonb_build_object('revived_from', ?::bigint, 'payload_edited', true),
                ?, ?
            )
            """;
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
        String insertQueue = """
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier,
                dedup_key, coalescable, state, priority, run_at, batch_id
            )
            SELECT ?, ?, ?,
                   CASE WHEN COALESCE((SELECT ordering FROM varde.topic WHERE id = ?), 0) = 1
                        THEN (hashtext(?) & 63)::smallint
                        ELSE NULL::smallint END,
                   ?, NULL, false, 0, 1, ?, ?
            """;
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
        String sql = """
            WITH target AS (%s),
            del AS (
                DELETE FROM varde.dead_letter d
                WHERE d.task_id IN (SELECT task_id FROM target)
                RETURNING d.task_id, d.created_at, d.topic_id, d.identifier, d.claims, d.failures, d.last_error,
                          d.batch_id
            ),
            %s,
            ins AS (
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
                )
                SELECT del.task_id, del.created_at, ?, del.topic_id, del.identifier, 4,
                       del.claims, del.failures, del.last_error
                FROM del
                RETURNING topic_id AS tid
            )
            SELECT ins.tid, count(*)::int FROM ins GROUP BY ins.tid
            """.formatted(targetSql, BatchSql.deadLetterMoved("del", false));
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
        String sql = """
            WITH target AS (%s),
            upd AS (
                UPDATE varde.run_queue q
                SET state  = 0,
                    run_at = ?
                WHERE q.task_id IN (SELECT task_id FROM target)
                  AND q.state = 2
                RETURNING q.topic_id AS tid
            )
            SELECT upd.tid, count(*)::int FROM upd GROUP BY upd.tid
            """.formatted(targetSql);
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
        String sql = """
            WITH target AS (%s),
            upd AS (
                UPDATE varde.run_queue q
                SET state  = 2,
                    run_at = ?
                WHERE q.task_id IN (SELECT task_id FROM target)
                  AND %s
                RETURNING q.topic_id AS tid
            )
            SELECT upd.tid, count(*)::int FROM upd GROUP BY upd.tid
            """.formatted(targetSql, eligible);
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
        String eligible = """
            q.state IN (0, 2) AND q.priority <> ?             AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = q.topic_id AND t.ordering = 0)""";
        List<Object> params = new ArrayList<>();
        String targetSql = target.queueSql(conn, eligible, List.of(priority), params);
        String sql = """
            WITH target AS (%s),
            upd AS (
                UPDATE varde.run_queue q
                SET priority = ?
                WHERE q.task_id IN (SELECT task_id FROM target)
                  AND %s
                RETURNING q.topic_id AS tid
            )
            SELECT upd.tid, count(*)::int FROM upd GROUP BY upd.tid
            """.formatted(targetSql, eligible);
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
        String deleteDeadSql = """
            WITH dl AS (
                DELETE FROM varde.dead_letter WHERE topic_id = ?
                RETURNING task_id, created_at
            ),
            body AS (
                DELETE FROM varde.task_body b
                USING dl
                WHERE b.created_at = dl.created_at AND b.id = dl.task_id
            )
            SELECT count(*) FROM dl
            """;
        long deadLetters;
        try (PreparedStatement ps = conn.prepareStatement(deleteDeadSql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                deadLetters = rs.getLong(1);
            }
        }

        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.task_attempt_error WHERE topic_id = ?")) {
            ps.setShort(1, topicId);
            ps.executeUpdate();
        }

        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.topic WHERE id = ?")) {
            ps.setShort(1, topicId);
            ps.executeUpdate();
        }
        return Optional.of(new DroppedTopic(topicId, deadLetters));
    }

    /** A task's recorded failed attempts, newest first. */
    List<VardeAdmin.AttemptError> attemptErrors(Connection conn, long taskId) throws SQLException {
        String sql = """
            SELECT e.attempt, e.failed_at, n.name, e.kind, e.error
            FROM varde.task_attempt_error e
            LEFT JOIN varde.node n ON n.id = e.node_id
            WHERE e.task_id = ?
            ORDER BY e.attempt DESC
            """;
        List<VardeAdmin.AttemptError> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new VardeAdmin.AttemptError(
                        rs.getInt(1),
                        rs.getTimestamp(2).toInstant(),
                        rs.getString(3),
                        VardeAdmin.AttemptKind.fromCode(rs.getShort(4)),
                        rs.getString(5)));
                }
            }
        }
        return out;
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
        String sql = """
            WITH doomed AS (
                SELECT o.completed_at, o.task_id
                FROM varde.task_outcome o
                WHERE o.topic_id = ?
                LIMIT ?
            ),
            outcomes AS (
                DELETE FROM varde.task_outcome o
                USING doomed d
                WHERE o.completed_at = d.completed_at AND o.task_id = d.task_id
                RETURNING o.task_id, o.created_at
            ),
            bodies AS (
                DELETE FROM varde.task_body b
                USING outcomes x
                WHERE b.created_at = x.created_at AND b.id = x.task_id
            )
            SELECT count(*)::int FROM outcomes
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    record DroppedTopic(short topicId, long deadLetters) {}

    Optional<NewTask> replayOutcome(Connection conn, long taskId, Instant completedAt) throws SQLException {
        List<Object> params = new ArrayList<>();
        params.add(taskId);
        params.add(Timestamp.from(completedAt));
        List<Replayed> replayed = replay(conn,
            "SELECT CAST(? AS bigint) AS task_id, CAST(? AS timestamptz) AS completed_at", params);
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
        String sql = """
            WITH target AS (%s),
            src AS MATERIALIZED (
                SELECT s.*, nextval('varde.task_id_seq') AS new_id
                FROM (
                    SELECT o.task_id, o.topic_id, o.identifier, b.content_type, b.payload, b.headers,
                           b.system_meta, b.root_id
                    FROM target tg
                    JOIN varde.task_outcome o ON o.completed_at = tg.completed_at AND o.task_id = tg.task_id
                    JOIN varde.task_body b ON b.created_at = o.created_at AND b.id = o.task_id
                    ORDER BY o.task_id ASC
                ) s
            ),
            body AS (
                INSERT INTO varde.task_body (
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                    parent_id, root_id
                )
                SELECT s.new_id, ?, s.topic_id, s.identifier, s.content_type, s.payload,
                       COALESCE(s.headers, '{}'::jsonb),
                       COALESCE(s.system_meta, '{}'::jsonb) || jsonb_build_object('replayed_from', s.task_id),
                       s.task_id, COALESCE(s.root_id, s.task_id)
                FROM src s
            ),
            rq AS (
                INSERT INTO varde.run_queue (
                    task_id, created_at, topic_id, lane_shard, identifier,
                    dedup_key, coalescable, state, priority, run_at
                )
                SELECT s.new_id, ?, s.topic_id,
                       CASE WHEN COALESCE(t.ordering, 0) = 1 THEN (hashtext(s.identifier) & 63)::smallint END,
                       s.identifier, NULL, false, 0, 0, ?
                FROM src s
                LEFT JOIN varde.topic t ON t.id = s.topic_id
            )
            SELECT s.task_id, s.new_id, s.topic_id FROM src s ORDER BY s.task_id ASC
            """.formatted(targetSql);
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

    /** Ordering code of a topic (0 = FIFO, 1 = SINGULAR), or empty if unknown. */
    Optional<Short> topicOrdering(Connection conn, short topicId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT ordering FROM varde.topic WHERE id = ?")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getShort(1)) : Optional.empty();
            }
        }
    }

    VardeAdmin.TopicStats topicStats(Connection conn, short topicId) throws SQLException {
        long ready = 0;
        long active = 0;
        long scheduled = 0;
        long dead = 0;
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT state, count(*) FROM varde.run_queue WHERE topic_id = ? GROUP BY state")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    switch (rs.getShort(1)) {
                        case 0 -> ready = rs.getLong(2);
                        case 1 -> active = rs.getLong(2);
                        case 2 -> scheduled = rs.getLong(2);
                        default -> {}
                    }
                }
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT count(*) FROM varde.dead_letter WHERE topic_id = ?")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    dead = rs.getLong(1);
                }
            }
        }
        return new VardeAdmin.TopicStats(ready, active, scheduled, dead);
    }

    Optional<NextScheduled> nextScheduledRun(Connection conn, short topicId) throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = "SELECT min(run_at) FROM varde.run_queue WHERE topic_id = ? AND state = 2";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    Timestamp next = rs.getTimestamp(1);
                    if (next != null) {
                        return Optional.of(new NextScheduled(next.toInstant(), now));
                    }
                }
                return Optional.empty();
            }
        }
    }

    List<VardeAdmin.TopicQueueSnapshot> queueSnapshots(Connection conn) throws SQLException {
        Instant takenAt = clock.txNow(conn);
        String sql = """
            SELECT t.name,
                   COALESCE(q.ready, 0)                                  AS ready,
                   COALESCE(q.active, 0)                                 AS active,
                   COALESCE(q.scheduled, 0)                              AS scheduled,
                   COALESCE(d.dead_letter, 0)                            AS dead_letter,
                   COALESCE(q.failing, 0) + COALESCE(d.dead_letter, 0)   AS failing,
                   q.oldest_ready_at,
                   LEAST(q.oldest_failing_at, d.oldest_dead_at)          AS oldest_failing_at
            FROM varde.topic t
            LEFT JOIN (
                SELECT topic_id,
                       count(*) FILTER (WHERE state = 0)                 AS ready,
                       count(*) FILTER (WHERE state = 1)                 AS active,
                       count(*) FILTER (WHERE state = 2)                 AS scheduled,
                       count(*) FILTER (WHERE failures > 0)              AS failing,
                       min(created_at) FILTER (WHERE state = 0)          AS oldest_ready_at,
                       min(first_failed_at) FILTER (WHERE failures > 0)  AS oldest_failing_at
                FROM varde.run_queue
                GROUP BY topic_id
            ) q ON q.topic_id = t.id
            LEFT JOIN (
                SELECT topic_id,
                       count(*)      AS dead_letter,
                       min(dead_at)  AS oldest_dead_at
                FROM varde.dead_letter
                GROUP BY topic_id
            ) d ON d.topic_id = t.id
            ORDER BY t.name ASC
            """;
        List<VardeAdmin.TopicQueueSnapshot> result = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Timestamp oldestReady = rs.getTimestamp(7);
                Timestamp oldestFailing = rs.getTimestamp(8);
                result.add(new VardeAdmin.TopicQueueSnapshot(
                    rs.getString(1),
                    rs.getLong(2),
                    rs.getLong(3),
                    rs.getLong(4),
                    rs.getLong(5),
                    rs.getLong(6),
                    oldestReady != null ? oldestReady.toInstant() : null,
                    oldestFailing != null ? oldestFailing.toInstant() : null,
                    takenAt
                ));
            }
        }
        return result;
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(Connection conn, short topicId, String topicName, int limit)
            throws SQLException {
        String sql = """
            SELECT task_id, identifier, claims, failures, created_at, dead_at,
                   content_type, payload, headers, last_error
            FROM varde.dead_letter
            WHERE topic_id = ?
            ORDER BY dead_at DESC
            LIMIT ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            return readDeadLetters(ps, topicName);
        }
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(
        Connection conn, short topicId, String topicName, long afterTaskId, int limit
    ) throws SQLException {
        String sql = """
            SELECT task_id, identifier, claims, failures, created_at, dead_at,
                   content_type, payload, headers, last_error
            FROM varde.dead_letter
            WHERE topic_id = ? AND task_id > ?
            ORDER BY task_id ASC
            LIMIT ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setLong(2, afterTaskId);
            ps.setInt(3, limit);
            return readDeadLetters(ps, topicName);
        }
    }

    private static List<VardeAdmin.DeadLetterTask> readDeadLetters(PreparedStatement ps, String topicName)
            throws SQLException {
        List<VardeAdmin.DeadLetterTask> result = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                result.add(new VardeAdmin.DeadLetterTask(
                    rs.getLong(1),
                    topicName,
                    rs.getString(2),
                    rs.getInt(3),
                    rs.getInt(4),
                    rs.getTimestamp(5).toInstant(),
                    rs.getTimestamp(6).toInstant(),
                    rs.getString(7),
                    rs.getBytes(8),
                    HeadersJson.decode(rs.getString(9)),
                    rs.getString(10)
                ));
            }
        }
        return result;
    }

    Optional<VardeAdmin.TaskSummary> findTask(Connection conn, long taskId) throws SQLException {
        String sql = """
            SELECT id, topic, identifier, state, claims, failures,
                   parent_id, root_id, created_at, completed_at, last_error, progress, progress_message
            FROM varde.task_view
            WHERE id = ?
            LIMIT 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readTaskSummary(rs)) : Optional.empty();
            }
        }
    }

    List<VardeAdmin.TaskSummary> searchByIdentifier(Connection conn, String identifier, int limit) throws SQLException {
        String sql = """
            SELECT id, topic, identifier, state, claims, failures,
                   parent_id, root_id, created_at, completed_at, last_error, progress, progress_message
            FROM varde.task_view
            WHERE identifier = ?
            ORDER BY id DESC
            LIMIT ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, identifier);
            ps.setInt(2, limit);
            List<VardeAdmin.TaskSummary> out = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readTaskSummary(rs));
                }
            }
            return out;
        }
    }

    List<VardeAdmin.TopicInfo> listTopics(Connection conn, Set<String> processingLocally) throws SQLException {
        String sql = """
            SELECT name, ordering, block_lane_on_dead_letter, paused_at, %s
            FROM varde.topic
            ORDER BY name ASC
            """.formatted(TopicStore.RETENTION_COLUMNS);
        List<VardeAdmin.TopicInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String name = rs.getString(1);
                Timestamp pausedTs = rs.getTimestamp(4);
                out.add(new VardeAdmin.TopicInfo(
                    name,
                    rs.getShort(2) == 1 ? Ordering.SINGULAR : Ordering.FIFO,
                    rs.getBoolean(3),
                    TopicStore.readRetention(rs, 5),
                    pausedTs != null ? pausedTs.toInstant() : null,
                    processingLocally.contains(name)
                ));
            }
        }
        return out;
    }

    List<VardeAdmin.NodeInfo> listNodes(Connection conn) throws SQLException {
        Instant clockNow = clock.clockNow(conn);
        String sql = """
            SELECT id, name, started_at, heartbeat_at, expires_at, stopped_at,
                   (stopped_at IS NULL AND expires_at > ?) AS alive
            FROM varde.node
            ORDER BY id DESC
            LIMIT 200
            """;
        List<VardeAdmin.NodeInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(clockNow));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp stoppedTs = rs.getTimestamp(6);
                    out.add(new VardeAdmin.NodeInfo(
                        rs.getLong(1),
                        rs.getString(2),
                        rs.getTimestamp(3).toInstant(),
                        rs.getTimestamp(4).toInstant(),
                        rs.getTimestamp(5).toInstant(),
                        stoppedTs != null ? stoppedTs.toInstant() : null,
                        rs.getBoolean(7)
                    ));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.ActiveTaskInfo> activeTasks(Connection conn, short topicId, String topicName, int limit)
            throws SQLException {
        String sql = """
            SELECT q.task_id, q.identifier, q.claims, q.failures, n.name, q.created_at,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
            FROM varde.run_queue q
            LEFT JOIN varde.node n ON n.id = q.node_id
            WHERE q.topic_id = ? AND q.state = 1
            ORDER BY q.task_id ASC
            LIMIT ?
            """;
        List<VardeAdmin.ActiveTaskInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    short rawProg = rs.getShort(7);
                    Integer progress = rs.wasNull() ? null : (int) rawProg;
                    Timestamp progTs = rs.getTimestamp(9);
                    Timestamp cancelTs = rs.getTimestamp(10);
                    out.add(new VardeAdmin.ActiveTaskInfo(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        rs.getInt(3),
                        rs.getInt(4),
                        rs.getString(5),
                        rs.getTimestamp(6).toInstant(),
                        progress,
                        rs.getString(8),
                        progTs != null ? progTs.toInstant() : null,
                        cancelTs != null ? cancelTs.toInstant() : null
                    ));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.QueuedTask> queuedTasks(
        Connection conn,
        short topicId,
        String topicName,
        VardeAdmin.@Nullable QueueState state,
        long afterTaskId,
        int limit
    ) throws SQLException {
        String sql = state != null
            ? """
              SELECT q.task_id, q.identifier, q.state, q.priority, q.claims, q.failures,
                     q.created_at, q.run_at, q.expires_at, n.name, q.progress, q.cancel_requested_at
              FROM varde.run_queue q
              LEFT JOIN varde.node n ON n.id = q.node_id
              WHERE q.topic_id = ? AND q.state = ? AND q.task_id > ?
              ORDER BY q.task_id ASC
              LIMIT ?
              """
            : """
              SELECT q.task_id, q.identifier, q.state, q.priority, q.claims, q.failures,
                     q.created_at, q.run_at, q.expires_at, n.name, q.progress, q.cancel_requested_at
              FROM (
                  (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 0 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 1 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 2 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
              ) q
              LEFT JOIN varde.node n ON n.id = q.node_id
              ORDER BY q.task_id ASC
              LIMIT ?
              """;
        List<VardeAdmin.QueuedTask> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            if (state != null) {
                ps.setShort(1, topicId);
                ps.setShort(2, state.code());
                ps.setLong(3, afterTaskId);
                ps.setInt(4, limit);
            } else {
                ps.setShort(1, topicId);
                ps.setLong(2, afterTaskId);
                ps.setInt(3, limit);
                ps.setShort(4, topicId);
                ps.setLong(5, afterTaskId);
                ps.setInt(6, limit);
                ps.setShort(7, topicId);
                ps.setLong(8, afterTaskId);
                ps.setInt(9, limit);
                ps.setInt(10, limit);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp expiresTs = rs.getTimestamp(9);
                    short rawProg = rs.getShort(11);
                    Integer progress = rs.wasNull() ? null : (int) rawProg;
                    Timestamp cancelTs = rs.getTimestamp(12);
                    out.add(new VardeAdmin.QueuedTask(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        VardeAdmin.QueueState.fromCode(rs.getShort(3)),
                        rs.getShort(4),
                        rs.getInt(5),
                        rs.getInt(6),
                        rs.getTimestamp(7).toInstant(),
                        rs.getTimestamp(8).toInstant(),
                        expiresTs != null ? expiresTs.toInstant() : null,
                        rs.getString(10),
                        progress,
                        cancelTs != null ? cancelTs.toInstant() : null
                    ));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.CompletedTask> recentOutcomes(Connection conn, short topicId, String topicName, int limit)
            throws SQLException {
        String sql = """
            SELECT task_id, identifier, outcome, claims, failures, created_at, completed_at, last_error
            FROM varde.task_outcome
            WHERE topic_id = ?
            ORDER BY completed_at DESC
            LIMIT ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            List<VardeAdmin.CompletedTask> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(readCompletedTask(rs, topicName));
                }
            }
            return result;
        }
    }

    List<VardeAdmin.CompletedTask> outcomes(
        Connection conn,
        short topicId,
        String topicName,
        Instant from,
        Instant to,
        VardeAdmin.@Nullable Outcome outcome,
        VardeAdmin.@Nullable OutcomeCursor before,
        int limit
    ) throws SQLException {
        // Keyset on (completed_at, task_id) DESC; the range bound on completed_at prunes outcome partitions
        String sql = """
            SELECT task_id, identifier, outcome, claims, failures, created_at, completed_at, last_error
            FROM varde.task_outcome
            WHERE topic_id = ?
              AND completed_at >= ? AND completed_at < ?
              AND (?::smallint IS NULL OR outcome = ?::smallint)
              AND (?::timestamptz IS NULL OR (completed_at, task_id) < (?::timestamptz, ?::bigint))
            ORDER BY completed_at DESC, task_id DESC
            LIMIT ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setTimestamp(2, Timestamp.from(from));
            ps.setTimestamp(3, Timestamp.from(to));
            if (outcome == null) {
                ps.setNull(4, Types.SMALLINT);
                ps.setNull(5, Types.SMALLINT);
            } else {
                ps.setShort(4, outcome.code());
                ps.setShort(5, outcome.code());
            }
            if (before == null) {
                ps.setNull(6, Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setNull(7, Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setNull(8, Types.BIGINT);
            } else {
                Timestamp at = Timestamp.from(before.completedAt());
                ps.setTimestamp(6, at);
                ps.setTimestamp(7, at);
                ps.setLong(8, before.taskId());
            }
            ps.setInt(9, limit);
            List<VardeAdmin.CompletedTask> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(readCompletedTask(rs, topicName));
                }
            }
            return result;
        }
    }

    List<VardeAdmin.OutcomeCounts> outcomeCounts(
        Connection conn,
        @Nullable Short topicId,
        Instant from,
        Instant to
    ) throws SQLException {
        String sql = """
            SELECT t.name, o.outcome, count(*)
            FROM varde.task_outcome o
            JOIN varde.topic t ON t.id = o.topic_id
            WHERE o.completed_at >= ? AND o.completed_at < ?
              AND (?::smallint IS NULL OR o.topic_id = ?::smallint)
            GROUP BY t.name, o.outcome
            ORDER BY t.name
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(from));
            ps.setTimestamp(2, Timestamp.from(to));
            if (topicId == null) {
                ps.setNull(3, Types.SMALLINT);
                ps.setNull(4, Types.SMALLINT);
            } else {
                ps.setShort(3, topicId);
                ps.setShort(4, topicId);
            }
            Map<String, Map<VardeAdmin.Outcome, Long>> byTopic = new LinkedHashMap<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    byTopic.computeIfAbsent(rs.getString(1), _ -> new EnumMap<>(VardeAdmin.Outcome.class))
                        .put(VardeAdmin.Outcome.fromCode(rs.getShort(2)), rs.getLong(3));
                }
            }
            List<VardeAdmin.OutcomeCounts> result = new ArrayList<>(byTopic.size());
            byTopic.forEach((name, counts) -> result.add(new VardeAdmin.OutcomeCounts(name, from, to, counts)));
            return result;
        }
    }

    private static VardeAdmin.CompletedTask readCompletedTask(ResultSet rs, String topicName) throws SQLException {
        return new VardeAdmin.CompletedTask(
            rs.getLong(1),
            topicName,
            rs.getString(2),
            VardeAdmin.Outcome.fromCode(rs.getShort(3)),
            rs.getInt(4),
            rs.getInt(5),
            rs.getTimestamp(6).toInstant(),
            rs.getTimestamp(7).toInstant(),
            rs.getString(8)
        );
    }

    private static VardeAdmin.TaskSummary readTaskSummary(ResultSet rs) throws SQLException {
        long rawParent = rs.getLong(7);
        Long parentId = rs.wasNull() ? null : rawParent;
        long rawRoot = rs.getLong(8);
        Long rootId = rs.wasNull() ? null : rawRoot;
        Timestamp completedTs = rs.getTimestamp(10);
        short rawProg = rs.getShort(12);
        Integer progress = rs.wasNull() ? null : (int) rawProg;
        return new VardeAdmin.TaskSummary(
            rs.getLong(1),
            rs.getString(2),
            rs.getString(3),
            rs.getString(4),
            rs.getInt(5),
            rs.getInt(6),
            parentId,
            rootId,
            rs.getTimestamp(9).toInstant(),
            completedTs != null ? completedTs.toInstant() : null,
            rs.getString(11),
            progress,
            rs.getString(13)
        );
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
