package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.PostgresProtocol.NextScheduled;

import org.jspecify.annotations.Nullable;

/** Read-only inspection queries behind {@code VardeAdmin}: topic stats, queue snapshots, task lookups, outcomes. */
final class AdminQueries {

    private final DbClock clock;

    AdminQueries(DbClock clock) {
        this.clock = clock;
    }

    /** A task's recorded failed attempts, newest first. */
    List<VardeAdmin.AttemptError> attemptErrors(Connection conn, long taskId) throws SQLException {
        String sql = Sql.load("admin/attempt_errors");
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

    /** Ordering code of a topic (0 = FIFO, 1 = SINGULAR), or empty if unknown. */
    Optional<Short> topicOrdering(Connection conn, int topicId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT ordering FROM varde.topic WHERE id = ?")) {
            ps.setInt(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getShort(1)) : Optional.empty();
            }
        }
    }

    VardeAdmin.TopicStats topicStats(Connection conn, int topicId) throws SQLException {
        String sql = """
            SELECT COALESCE(q.ready, 0),
                   COALESCE(q.active, 0),
                   COALESCE(q.scheduled, 0),
                   (SELECT count(*) FROM varde.dead_letter WHERE topic_id = ?),
                   COALESCE(q.suspended, 0)
            FROM (
                SELECT count(*) FILTER (WHERE state = 0) AS ready,
                       count(*) FILTER (WHERE state = 1) AS active,
                       count(*) FILTER (WHERE state = 2) AS scheduled,
                       count(*) FILTER (WHERE state = 3) AS suspended
                FROM varde.run_queue
                WHERE topic_id = ?
            ) q
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            ps.setInt(2, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return new VardeAdmin.TopicStats(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4), rs.getLong(5));
                }
            }
        }
        return new VardeAdmin.TopicStats(0, 0, 0, 0, 0);
    }

    Optional<NextScheduled> nextScheduledRun(Connection conn, int topicId) throws SQLException {
        Instant now = clock.txNow(conn);
        String sql = "SELECT min(run_at) FROM varde.run_queue WHERE topic_id = ? AND state = 2";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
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
        String sql = Sql.load("admin/queue_snapshots");
        List<VardeAdmin.TopicQueueSnapshot> result = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, clock.offsetMicros());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp oldestReady = rs.getTimestamp(7);
                    Timestamp oldestFailing = rs.getTimestamp(8);
                    Instant takenAt = rs.getTimestamp(9).toInstant();
                    result.add(new VardeAdmin.TopicQueueSnapshot(
                        rs.getString(1),
                        rs.getLong(2),
                        rs.getLong(3),
                        rs.getLong(4),
                        rs.getLong(5),
                        rs.getLong(6),
                        oldestReady != null ? oldestReady.toInstant() : null,
                        oldestFailing != null ? oldestFailing.toInstant() : null,
                        takenAt,
                        rs.getLong(10)
                    ));
                }
            }
        }
        return result;
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(Connection conn, int topicId, String topicName, int limit)
            throws SQLException {
        String sql = Sql.load("admin/dead_letters");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            ps.setInt(2, limit);
            return readDeadLetters(ps, topicName);
        }
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(
        Connection conn, int topicId, String topicName, long afterTaskId, int limit
    ) throws SQLException {
        String sql = Sql.load("admin/dead_letters_after");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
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
        String sql = Sql.load("admin/find_task");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readTaskSummary(rs)) : Optional.empty();
            }
        }
    }

    List<VardeAdmin.TaskSummary> searchByIdentifier(Connection conn, String identifier, int limit) throws SQLException {
        String sql = Sql.load("admin/search_by_identifier");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, identifier);
            ps.setInt(2, limit);
            ps.setString(3, identifier);
            ps.setInt(4, limit);
            ps.setInt(5, limit);
            ps.setString(6, identifier);
            ps.setInt(7, limit);
            ps.setInt(8, limit);
            ps.setInt(9, limit);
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
        String sql = Sql.load("admin/list_topics").formatted(TopicStore.RETENTION_COLUMNS);
        List<VardeAdmin.TopicInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String name = rs.getString(1);
                Timestamp pausedTs = rs.getTimestamp(3);
                out.add(new VardeAdmin.TopicInfo(
                    name,
                    Ordering.fromCode(rs.getShort(2)),
                    TopicStore.readRetention(rs, 4),
                    pausedTs != null ? pausedTs.toInstant() : null,
                    processingLocally.contains(name),
                    rs.getString(10),
                    rs.getString(11),
                    TopicStore.readAutoRevive(rs, 12),
                    LaneBlocking.fromCode(rs.getShort(14))
                ));
            }
        }
        return out;
    }

    List<VardeAdmin.NodeInfo> listNodes(Connection conn) throws SQLException {
        String sql = Sql.load("admin/list_nodes");
        List<VardeAdmin.NodeInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, clock.offsetMicros());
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

    List<VardeAdmin.ActiveTaskInfo> activeTasks(Connection conn, int topicId, String topicName, int limit)
            throws SQLException {
        String sql = Sql.load("admin/active_tasks");
        List<VardeAdmin.ActiveTaskInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp cancelTs = rs.getTimestamp(7);
                    out.add(new VardeAdmin.ActiveTaskInfo(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        rs.getInt(3),
                        rs.getInt(4),
                        rs.getString(5),
                        rs.getTimestamp(6).toInstant(),
                        cancelTs != null ? cancelTs.toInstant() : null
                    ));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.QueuedTask> queuedTasks(
        Connection conn,
        int topicId,
        String topicName,
        VardeAdmin.@Nullable QueueState state,
        long afterTaskId,
        int limit
    ) throws SQLException {
        String sql = state != null
            ? """
              SELECT q.task_id, q.identifier, q.state, q.priority, q.claims, q.failures,
                     q.created_at, q.run_at, q.expires_at, n.name, q.cancel_requested_at, q.suspend_reason
              FROM varde.run_queue q
              LEFT JOIN varde.node n ON n.id = q.node_id
              WHERE q.topic_id = ? AND q.state = ? AND q.task_id > ?
              ORDER BY q.task_id ASC
              LIMIT ?
              """
            : """
              SELECT q.task_id, q.identifier, q.state, q.priority, q.claims, q.failures,
                     q.created_at, q.run_at, q.expires_at, n.name, q.cancel_requested_at, q.suspend_reason
              FROM (
                  (SELECT task_id, identifier, state, priority, claims, failures, created_at, run_at, expires_at, node_id, cancel_requested_at, suspend_reason
                   FROM varde.run_queue WHERE topic_id = ? AND state = 0 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT task_id, identifier, state, priority, claims, failures, created_at, run_at, expires_at, node_id, cancel_requested_at, suspend_reason
                   FROM varde.run_queue WHERE topic_id = ? AND state = 1 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT task_id, identifier, state, priority, claims, failures, created_at, run_at, expires_at, node_id, cancel_requested_at, suspend_reason
                   FROM varde.run_queue WHERE topic_id = ? AND state = 2 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT task_id, identifier, state, priority, claims, failures, created_at, run_at, expires_at, node_id, cancel_requested_at, suspend_reason
                   FROM varde.run_queue WHERE topic_id = ? AND state = 3 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
              ) q
              LEFT JOIN varde.node n ON n.id = q.node_id
              ORDER BY q.task_id ASC
              LIMIT ?
              """;
        List<VardeAdmin.QueuedTask> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            if (state != null) {
                ps.setInt(1, topicId);
                ps.setShort(2, state.code());
                ps.setLong(3, afterTaskId);
                ps.setInt(4, limit);
            } else {
                ps.setInt(1, topicId);
                ps.setLong(2, afterTaskId);
                ps.setInt(3, limit);
                ps.setInt(4, topicId);
                ps.setLong(5, afterTaskId);
                ps.setInt(6, limit);
                ps.setInt(7, topicId);
                ps.setLong(8, afterTaskId);
                ps.setInt(9, limit);
                ps.setInt(10, topicId);
                ps.setLong(11, afterTaskId);
                ps.setInt(12, limit);
                ps.setInt(13, limit);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp expiresTs = rs.getTimestamp(9);
                    Timestamp cancelTs = rs.getTimestamp(11);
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
                        cancelTs != null ? cancelTs.toInstant() : null,
                        rs.getString(12)
                    ));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.CompletedTask> recentOutcomes(Connection conn, int topicId, String topicName, int limit)
            throws SQLException {
        String sql = Sql.load("admin/recent_outcomes");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, topicId);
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
        int topicId,
        String topicName,
        Instant from,
        Instant to,
        VardeAdmin.@Nullable Outcome outcome,
        VardeAdmin.@Nullable OutcomeCursor before,
        int limit
    ) throws SQLException {
        // Keyset on (completed_at, task_id) DESC; distinct SQL per optional predicate so generic plans narrow the index
        StringBuilder extra = new StringBuilder();
        if (outcome != null) {
            extra.append("\n  AND outcome = ?::smallint");
        }
        if (before != null) {
            extra.append("\n  AND (completed_at, task_id) < (?::timestamptz, ?::bigint)");
        }
        String sql = Sql.load("admin/outcomes").formatted(extra.toString());
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int idx = 1;
            ps.setInt(idx++, topicId);
            ps.setTimestamp(idx++, Timestamp.from(from));
            ps.setTimestamp(idx++, Timestamp.from(to));
            if (outcome != null) {
                ps.setShort(idx++, outcome.code());
            }
            if (before != null) {
                ps.setTimestamp(idx++, Timestamp.from(before.completedAt()));
                ps.setLong(idx++, before.taskId());
            }
            ps.setInt(idx, limit);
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
        @Nullable Integer topicId,
        Instant from,
        Instant to
    ) throws SQLException {
        String sql = Sql.load("admin/outcome_counts").formatted(
            topicId != null ? "\n  AND o.topic_id = ?::smallint" : "");
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(from));
            ps.setTimestamp(2, Timestamp.from(to));
            if (topicId != null) {
                ps.setInt(3, topicId);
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
            rs.getString(8),
            rs.getString(9),
            rs.getString(10)
        );
    }

    long count(Connection conn, AdminTarget target, AdminTarget.Kind kind) throws SQLException {
        List<Object> params = new ArrayList<>();
        String inner = target.readOnlySql(kind, false, params);
        String sql = "SELECT count(*) FROM (" + inner + ") t";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            AdminTarget.bind(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    List<VardeAdmin.TaskSummary> preview(Connection conn, AdminTarget target, AdminTarget.Kind kind)
            throws SQLException {
        return query(conn, target, kind, false);
    }

    List<VardeAdmin.TaskSummary> query(
        Connection conn, AdminTarget target, AdminTarget.Kind kind, boolean descending
    ) throws SQLException {
        List<Object> params = new ArrayList<>();
        String inner = target.readOnlySql(kind, true, descending, params);
        String dir = descending ? "DESC" : "ASC";
        String sql = """
            WITH target AS (
            """ + inner + """
            )
            SELECT v.id, v.topic, v.identifier, v.state, v.claims, v.failures,
                   v.parent_id, v.root_id, v.created_at, v.completed_at, v.last_error, v.headers,
                   v.discard_reason, v.discarded_by
            FROM target t
            JOIN varde.task_view v ON v.id = t.task_id
            ORDER BY v.id""" + " " + dir + "\n";
        List<VardeAdmin.TaskSummary> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            AdminTarget.bind(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readTaskSummary(rs));
                }
            }
        }
        return out;
    }

    Optional<Long> resolveTaskId(Connection conn, Instant timestamp, boolean preceding) throws SQLException {
        String agg = preceding ? "max" : "min";
        String op = preceding ? "<=" : ">=";
        String dir = preceding ? "DESC" : "ASC";
        String sql = Sql.load("admin/resolve_task_id").formatted(agg, op, dir, op, dir, op, dir);
        Timestamp ts = Timestamp.from(timestamp);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, ts);
            ps.setTimestamp(2, ts);
            ps.setTimestamp(3, ts);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                long id = rs.getLong(1);
                return rs.wasNull() ? Optional.empty() : Optional.of(id);
            }
        }
    }

    List<VardeAdmin.TaskSummary> lineage(Connection conn, long taskId, int limit) throws SQLException {
        long rootId;
        String findRootSql = "SELECT id, root_id FROM varde.task_view WHERE id = ? LIMIT 1";
        try (PreparedStatement ps = conn.prepareStatement(findRootSql)) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return List.of();
                }
                long rawRoot = rs.getLong(2);
                rootId = rs.wasNull() ? rs.getLong(1) : rawRoot;
            }
        }
        String sql = """
            SELECT id, topic, identifier, state, claims, failures,
                   parent_id, root_id, created_at, completed_at, last_error, headers,
                   discard_reason, discarded_by
            FROM varde.task_view
            WHERE id = ? OR root_id = ?
            ORDER BY id ASC
            LIMIT ?
            """;
        List<VardeAdmin.TaskSummary> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, rootId);
            ps.setLong(2, rootId);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readTaskSummary(rs));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.RateLimitOverride> rateLimits(Connection conn) throws SQLException {
        String sql = """
            SELECT name,
                   (rate_limit->>'permits')::int,
                   (rate_limit->>'per_ms')::bigint,
                   (rate_limit->>'burst')::int,
                   (rate_limit->>'updated_at')::timestamptz,
                   rate_limit->>'updated_by',
                   (rate_limit->>'revision')::bigint
            FROM varde.topic
            WHERE rate_limit IS NOT NULL
            ORDER BY name
            """;
        List<VardeAdmin.RateLimitOverride> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                out.add(readRateLimitOverride(rs));
            }
        }
        return out;
    }

    Optional<VardeAdmin.RateLimitOverride> rateLimit(Connection conn, String topic) throws SQLException {
        String sql = """
            SELECT name,
                   (rate_limit->>'permits')::int,
                   (rate_limit->>'per_ms')::bigint,
                   (rate_limit->>'burst')::int,
                   (rate_limit->>'updated_at')::timestamptz,
                   rate_limit->>'updated_by',
                   (rate_limit->>'revision')::bigint
            FROM varde.topic
            WHERE name = ? AND rate_limit IS NOT NULL
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, topic);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readRateLimitOverride(rs)) : Optional.empty();
            }
        }
    }

    private static VardeAdmin.RateLimitOverride readRateLimitOverride(ResultSet rs) throws SQLException {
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

    static VardeAdmin.TaskSummary readTaskSummary(ResultSet rs) throws SQLException {
        long rawParent = rs.getLong(7);
        Long parentId = rs.wasNull() ? null : rawParent;
        long rawRoot = rs.getLong(8);
        Long rootId = rs.wasNull() ? null : rawRoot;
        Timestamp completedTs = rs.getTimestamp(10);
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
            HeadersJson.decode(rs.getString(12)),
            rs.getString(13),
            rs.getString(14)
        );
    }
}
