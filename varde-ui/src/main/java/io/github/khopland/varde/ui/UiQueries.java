package io.github.khopland.varde.ui;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import javax.sql.DataSource;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Read/admin SQL queries for {@link VardeUiServer} covering core inspection extras (payloads)
 * and optional modules ({@code varde-flow}, {@code varde-feed}, {@code varde-recurring}) without requiring
 * compile-time dependencies on those modules.
 */
final class UiQueries {

    private static final Logger log = LoggerFactory.getLogger(UiQueries.class);
    private static final int QUERY_TIMEOUT_SECONDS = 5;
    /** Who the pause of a feed is by, next to the reason the operator gave. */
    static final String PAUSED_BY = "dashboard";
    /** A feed's polls are tasks of this topic, with the partition as identifier and payload. */
    private static final String FEED_TOPIC_PREFIX = "feed.";
    private static final TypeRef<String> STRING_TYPE = TypeRef.of(String.class);
    private static final int MAX_PAYLOAD_PREVIEW_BYTES = 64 * 1024;

    private UiQueries() {}

    record Capabilities(boolean flow, boolean feed, boolean recurring, boolean writable, boolean flowAdmin, boolean feedAdmin) {}

    record FlowWorkflowCountsRow(String workflow, Map<String, Long> counts) {}

    record TaskPayload(
        String contentType,
        @Nullable String payloadText,
        int payloadBytes,
        boolean payloadTruncated,
        String headersJson,
        @Nullable Integer priority,
        @Nullable Instant runAt,
        @Nullable String lockedBy
    ) {}

    record FlowRunRow(
        String id,
        String workflowName,
        String businessKey,
        String status,
        int workflowVersion,
        int generation,
        int failedActivations,
        @Nullable String parentRunId,
        boolean cancelRequested,
        @Nullable String errorJson,
        Instant createdAt,
        Instant updatedAt,
        @Nullable Instant finishedAt
    ) {}

    record FlowEventRow(
        int generation,
        String branchPath,
        int seq,
        String kind,
        String name,
        String status,
        int attempt,
        @Nullable String valueType,
        @Nullable String payloadText,
        @Nullable String errorJson,
        @Nullable Integer durationMs,
        Instant createdAt
    ) {}

    record FlowStateRow(String stateKey, String contentType, @Nullable String payloadText, Instant updatedAt) {}

    record FlowSignalRow(
        long id,
        String signalName,
        @Nullable String dedupKey,
        String contentType,
        @Nullable String payloadText,
        Instant receivedAt,
        @Nullable Instant consumedAt,
        @Nullable Integer consumedSeq
    ) {}

    record FlowRunDetail(
        FlowRunRow run,
        @Nullable String inputText,
        @Nullable String outputText,
        List<FlowEventRow> events,
        List<FlowStateRow> state,
        List<FlowSignalRow> signals,
        List<FlowRunRow> children
    ) {}

    record FeedSummaryRow(
        String feedName,
        boolean paused,
        int skipFailing,
        int partitionCount,
        int pausedPartitions,
        int failingPartitions,
        long itemsIngested,
        long itemsRejected,
        @Nullable Instant lastPolledAt,
        @Nullable Instant lastMovedAt,
        Instant updatedAt
    ) {}

    record FeedPartitionRow(
        String partitionName,
        @Nullable String cursorValue,
        long version,
        boolean paused,
        long itemsIngested,
        long itemsRejected,
        int failures,
        @Nullable Instant failingSince,
        @Nullable String lastError,
        @Nullable Instant lastPolledAt,
        @Nullable Instant lastMovedAt
    ) {}

    record FeedReplayRow(
        String id,
        String partitionName,
        String fromCursor,
        String toCursor,
        String currentCursor,
        String status,
        long itemsReplayed,
        Instant createdAt,
        @Nullable Instant finishedAt
    ) {}

    record FeedHistoryRow(
        long id,
        @Nullable String partitionName,
        String action,
        @Nullable String detail,
        Instant occurredAt
    ) {}

    record FeedDetail(
        FeedSummaryRow summary,
        List<FeedPartitionRow> partitions,
        List<FeedReplayRow> replays,
        List<FeedHistoryRow> history
    ) {}

    record ScheduleRow(
        String name,
        String topicName,
        String identifier,
        @Nullable String cronExpr,
        @Nullable Long intervalMs,
        String zoneId,
        boolean paused,
        Instant nextFireAt,
        @Nullable Instant lastFiredAt,
        Instant updatedAt
    ) {}

    static Capabilities detectCapabilities(DataSource ds, String schema, boolean writable, boolean flowAdmin, boolean feedAdmin) {
        String sql = """
            SELECT
              to_regclass(? || '.workflow_run') IS NOT NULL AS has_flow,
              to_regclass(? || '.feed') IS NOT NULL AS has_feed,
              to_regclass(? || '.schedule') IS NOT NULL AS has_recurring
            """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setString(1, schema);
            ps.setString(2, schema);
            ps.setString(3, schema);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return new Capabilities(rs.getBoolean(1), rs.getBoolean(2), rs.getBoolean(3), writable, flowAdmin, feedAdmin);
                }
            }
            return new Capabilities(false, false, false, writable, flowAdmin, feedAdmin);
        } catch (SQLException e) {
            throw new VardeException("Failed to detect UI capabilities", e);
        }
    }

    static @Nullable TaskPayload loadTaskPayload(DataSource ds, long taskId, Instant createdAt) {
        String sql = """
            SELECT COALESCE(q.content_type, d.content_type, o.content_type) AS content_type,
                   COALESCE(octet_length(q.payload), octet_length(d.payload), octet_length(o.payload), 0) AS payload_len,
                   COALESCE(
                       substring(q.payload FROM 1 FOR ?),
                       substring(d.payload FROM 1 FOR ?),
                       substring(o.payload FROM 1 FOR ?)
                   ) AS payload_slice,
                   COALESCE(q.headers, d.headers, o.headers)::text AS headers_json,
                   q.priority AS priority,
                   q.run_at AS run_at,
                   n.name AS locked_by
              FROM (SELECT ?::bigint AS id, ?::timestamptz AS created_at) t
              LEFT JOIN varde.run_queue q ON q.task_id = t.id
              LEFT JOIN varde.node n ON n.id = q.node_id
              LEFT JOIN varde.dead_letter d ON d.task_id = t.id
              LEFT JOIN LATERAL (
                  SELECT o.content_type, o.payload, o.headers
                    FROM varde.task_outcome o
                   WHERE o.task_id = t.id
                     AND o.completed_at >= t.created_at
                   ORDER BY o.completed_at DESC
                   LIMIT 1
              ) o ON q.task_id IS NULL AND d.task_id IS NULL
             WHERE q.task_id IS NOT NULL OR d.task_id IS NOT NULL OR o.content_type IS NOT NULL
            """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setInt(1, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setInt(2, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setInt(3, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setLong(4, taskId);
            ps.setTimestamp(5, Timestamp.from(createdAt));
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                String contentType = rs.getString(1);
                if (contentType == null) {
                    contentType = "application/octet-stream";
                }
                int totalBytes = rs.getInt(2);
                byte[] slice = rs.getBytes(3);
                String headersJson = rs.getString(4);
                int rawPriority = rs.getInt(5);
                Integer priority = rs.wasNull() ? null : rawPriority;
                Timestamp rawRunAt = rs.getTimestamp(6);
                Instant runAt = rawRunAt != null ? rawRunAt.toInstant() : null;
                String lockedBy = rs.getString(7);
                boolean truncated = totalBytes > MAX_PAYLOAD_PREVIEW_BYTES;
                String text = decodeTextPreview(slice, contentType);
                return new TaskPayload(
                    contentType,
                    text,
                    totalBytes,
                    truncated,
                    headersJson != null ? headersJson : "{}",
                    priority,
                    runAt,
                    lockedBy
                );
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to load task payload", e);
        }
    }

    /** Runs by status of every workflow with runs, and of the {@code registered} ones without. */
    static List<FlowWorkflowCountsRow> listFlowCounts(DataSource ds, List<String> registered) {
        String sql = """
            SELECT workflow_name, status, COUNT(*)
              FROM varde.workflow_run
             GROUP BY workflow_name, status
             ORDER BY workflow_name ASC, status ASC
            """;
        Map<String, Map<String, Long>> byWorkflow = new TreeMap<>();
        for (String workflow : registered) {
            byWorkflow.put(workflow, new LinkedHashMap<>());
        }
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String wf = rs.getString(1);
                    String status = flowStatusName(rs.getShort(2));
                    long count = rs.getLong(3);
                    byWorkflow.computeIfAbsent(wf, k -> new LinkedHashMap<>()).put(status, count);
                }
            }
            List<FlowWorkflowCountsRow> rows = new ArrayList<>(byWorkflow.size());
            for (Map.Entry<String, Map<String, Long>> e : byWorkflow.entrySet()) {
                rows.add(new FlowWorkflowCountsRow(e.getKey(), e.getValue()));
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to count workflow runs", e);
        }
    }

    static List<FlowRunRow> listFlowRuns(
        DataSource ds, @Nullable String workflow, @Nullable Integer statusCode, @Nullable String businessKey, int limit
    ) {
        StringBuilder sql = new StringBuilder("""
            SELECT id, workflow_name, business_key, status, workflow_version, generation,
                   failed_activations, parent_run_id, cancel_requested, error_json::text,
                   created_at, updated_at, finished_at
              FROM varde.workflow_run
             WHERE 1 = 1
            """);
        List<Object> params = new ArrayList<>();
        if (workflow != null && !workflow.isBlank()) {
            sql.append(" AND workflow_name = ?");
            params.add(workflow);
        }
        if (statusCode != null) {
            sql.append(" AND status = ?");
            params.add(statusCode.shortValue());
        }
        if (businessKey != null && !businessKey.isBlank()) {
            sql.append(" AND business_key = ?");
            params.add(businessKey);
        }
        sql.append(" ORDER BY updated_at DESC LIMIT ?");
        params.add(limit);

        List<FlowRunRow> rows = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            for (int i = 0; i < params.size(); i++) {
                ps.setObject(i + 1, params.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(readFlowRun(rs));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list workflow runs", e);
        }
    }

    static @Nullable FlowRunDetail loadFlowRunDetail(DataSource ds, UUID runId) {
        String runSql = """
            SELECT id, workflow_name, business_key, status, workflow_version, generation,
                   failed_activations, parent_run_id, cancel_requested, error_json::text,
                   created_at, updated_at, finished_at,
                   input_content_type, substring(input_payload FROM 1 FOR ?),
                   output_content_type, substring(output_payload FROM 1 FOR ?)
              FROM varde.workflow_run
             WHERE id = ?
            """;
        try (Connection conn = ds.getConnection()) {
            FlowRunRow run;
            String inputText;
            String outputText;
            try (PreparedStatement ps = conn.prepareStatement(runSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setInt(1, MAX_PAYLOAD_PREVIEW_BYTES);
                ps.setInt(2, MAX_PAYLOAD_PREVIEW_BYTES);
                ps.setObject(3, runId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    run = readFlowRun(rs);
                    inputText = decodeTextPreview(rs.getBytes(15), rs.getString(14));
                    outputText = decodeTextPreview(rs.getBytes(17), rs.getString(16));
                }
            }

            List<FlowEventRow> events = new ArrayList<>();
            String evSql = """
                SELECT generation, step_path, ordinal, kind, name, status, attempt, value_type,
                       content_type, substring(payload FROM 1 FOR ?), error_json::text, duration_ms, created_at
                  FROM varde.workflow_event
                 WHERE run_id = ? AND generation >= 0
                 ORDER BY generation ASC, ordinal ASC
                 LIMIT 1000
                """;
            try (PreparedStatement ps = conn.prepareStatement(evSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setInt(1, 8192);
                ps.setObject(2, runId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        int rawDur = rs.getInt(12);
                        Integer dur = rs.wasNull() ? null : rawDur;
                        events.add(new FlowEventRow(
                            rs.getInt(1),
                            rs.getString(2),
                            rs.getInt(3),
                            flowEventKindName(rs.getShort(4)),
                            rs.getString(5),
                            flowEventStatusName(rs.getShort(6)),
                            rs.getInt(7),
                            rs.getString(8),
                            decodeTextPreview(rs.getBytes(10), rs.getString(9)),
                            rs.getString(11),
                            dur,
                            rs.getTimestamp(13).toInstant()
                        ));
                    }
                }
            }

            List<FlowStateRow> states = new ArrayList<>();
            String stSql = """
                SELECT e.key AS state_key,
                       e.value->>'content_type' AS content_type,
                       substring(decode(e.value->>'payload_b64', 'base64') FROM 1 FOR ?),
                       (e.value->>'updated_at')::timestamptz AS updated_at
                  FROM varde.workflow_run r,
                       LATERAL jsonb_each(COALESCE(r.state_json, '{}'::jsonb)) AS e(key, value)
                 WHERE r.id = ?
                 ORDER BY e.key ASC
                 LIMIT 200
                """;
            try (PreparedStatement ps = conn.prepareStatement(stSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setInt(1, 16384);
                ps.setObject(2, runId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        states.add(new FlowStateRow(
                            rs.getString(1),
                            rs.getString(2),
                            decodeTextPreview(rs.getBytes(3), rs.getString(2)),
                            rs.getTimestamp(4).toInstant()
                        ));
                    }
                }
            }

            List<FlowSignalRow> signals = new ArrayList<>();
            String sigSql = """
                SELECT signal_id, name, dedup_key, content_type, substring(payload FROM 1 FOR ?),
                       created_at, consumed_at, consumed_step_path
                  FROM varde.workflow_event
                 WHERE run_id = ? AND kind = 12
                 ORDER BY signal_id DESC
                 LIMIT 200
                """;
            try (PreparedStatement ps = conn.prepareStatement(sigSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setInt(1, 8192);
                ps.setObject(2, runId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Timestamp consumed = rs.getTimestamp(7);
                        signals.add(new FlowSignalRow(
                            rs.getLong(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4),
                            decodeTextPreview(rs.getBytes(5), rs.getString(4)),
                            rs.getTimestamp(6).toInstant(),
                            consumed != null ? consumed.toInstant() : null,
                            null
                        ));
                    }
                }
            }

            List<FlowRunRow> children = new ArrayList<>();
            String childSql = """
                SELECT id, workflow_name, business_key, status, workflow_version, generation,
                       failed_activations, parent_run_id, cancel_requested, error_json::text,
                       created_at, updated_at, finished_at
                  FROM varde.workflow_run
                 WHERE parent_run_id = ?
                 ORDER BY created_at ASC
                 LIMIT 200
                """;
            try (PreparedStatement ps = conn.prepareStatement(childSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setObject(1, runId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        children.add(readFlowRun(rs));
                    }
                }
            }

            return new FlowRunDetail(run, inputText, outputText, events, states, signals, children);
        } catch (SQLException e) {
            throw new VardeException("Failed to load workflow run detail", e);
        }
    }

    /**
     * Each feed with totals over its partitions. {@code partitionFilter} goes into the partition aggregate and
     * {@code tail} after the join, so a single feed's summary only reads that feed's partitions.
     */
    private static String feedSummarySql(String partitionFilter, String tail) {
        return """
            SELECT f.feed_name,
                   f.paused,
                   f.skip_failing,
                   COALESCE(p.partition_count, 0),
                   COALESCE(p.paused_partitions, 0),
                   COALESCE(p.failing_partitions, 0),
                   COALESCE(p.items_ingested, 0),
                   COALESCE(p.items_rejected, 0),
                   p.last_polled_at,
                   p.last_moved_at,
                   f.updated_at
              FROM varde.feed f
              LEFT JOIN (
                  SELECT feed_name,
                         count(*)::int AS partition_count,
                         count(*) FILTER (WHERE paused)::int AS paused_partitions,
                         count(*) FILTER (WHERE failures > 0)::int AS failing_partitions,
                         COALESCE(sum(items_ingested), 0)::bigint AS items_ingested,
                         COALESCE(sum(items_rejected), 0)::bigint AS items_rejected,
                         max(last_polled_at) AS last_polled_at,
                         max(last_moved_at) AS last_moved_at
                    FROM varde.feed_partition
                   WHERE replay_id = ''%s
                   GROUP BY feed_name
              ) p ON p.feed_name = f.feed_name
             %s
            """.formatted(partitionFilter, tail);
    }

    static List<FeedSummaryRow> listFeeds(DataSource ds) {
        String sql = feedSummarySql("", "ORDER BY f.feed_name ASC\n LIMIT 500");
        List<FeedSummaryRow> rows = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(readFeedSummary(rs));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list feeds", e);
        }
    }

    static @Nullable FeedDetail loadFeedDetail(DataSource ds, String feedName) {
        String summarySql = feedSummarySql(" AND feed_name = ?", "WHERE f.feed_name = ?");
        try (Connection conn = ds.getConnection()) {
            FeedSummaryRow summary;
            try (PreparedStatement ps = conn.prepareStatement(summarySql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setString(1, feedName);
                ps.setString(2, feedName);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    summary = readFeedSummary(rs);
                }
            }

            List<FeedPartitionRow> partitions = new ArrayList<>();
            String partSql = """
                SELECT partition_name, cursor_value, version, paused, items_ingested, items_rejected,
                       failures, failing_since, last_error, last_polled_at, last_moved_at
                  FROM varde.feed_partition
                 WHERE feed_name = ? AND replay_id = ''
                 ORDER BY partition_name ASC
                 LIMIT 1000
                """;
            try (PreparedStatement ps = conn.prepareStatement(partSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setString(1, feedName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Timestamp failingSince = rs.getTimestamp(8);
                        Timestamp polled = rs.getTimestamp(10);
                        Timestamp moved = rs.getTimestamp(11);
                        partitions.add(new FeedPartitionRow(
                            rs.getString(1),
                            rs.getString(2),
                            rs.getLong(3),
                            rs.getBoolean(4),
                            rs.getLong(5),
                            rs.getLong(6),
                            rs.getInt(7),
                            failingSince != null ? failingSince.toInstant() : null,
                            rs.getString(9),
                            polled != null ? polled.toInstant() : null,
                            moved != null ? moved.toInstant() : null
                        ));
                    }
                }
            }

            List<FeedReplayRow> replays = new ArrayList<>();
            String repSql = """
                SELECT replay_id, partition_name, lower_cursor_value, upper_cursor_value, cursor_value,
                       replay_status, items_ingested, created_at, completed_at
                  FROM varde.feed_partition
                 WHERE feed_name = ? AND replay_id <> ''
                 ORDER BY created_at DESC
                 LIMIT 50
                """;
            try (PreparedStatement ps = conn.prepareStatement(repSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setString(1, feedName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Timestamp fin = rs.getTimestamp(9);
                        replays.add(new FeedReplayRow(
                            rs.getString(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4),
                            rs.getString(5),
                            feedReplayStatusName(rs.getShort(6)),
                            rs.getLong(7),
                            rs.getTimestamp(8).toInstant(),
                            fin != null ? fin.toInstant() : null
                        ));
                    }
                }
            }

            List<FeedHistoryRow> history = new ArrayList<>();
            String histSql = """
                SELECT id, partition_name, action, detail, occurred_at
                  FROM varde.feed_history
                 WHERE feed_name = ?
                 ORDER BY occurred_at DESC, id DESC
                 LIMIT 100
                """;
            try (PreparedStatement ps = conn.prepareStatement(histSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setString(1, feedName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        history.add(new FeedHistoryRow(
                            rs.getLong(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4),
                            rs.getTimestamp(5).toInstant()
                        ));
                    }
                }
            }

            return new FeedDetail(summary, partitions, replays, history);
        } catch (SQLException e) {
            throw new VardeException("Failed to load feed detail", e);
        }
    }

    /**
     * Pauses or resumes a feed, or one partition of it, as {@code VardeFeeds} does: the flags, the history
     * and, on resume, the polls of what may run again are one transaction. A partition's version goes up,
     * so a poll that is under way can't commit over the change.
     *
     * @return false if there is no such feed or partition
     */
    static boolean setFeedPaused(
        DataSource ds, Varde varde, String feedName, @Nullable String partitionName, boolean paused, @Nullable String reason
    ) {
        boolean known;
        boolean woken = false;
        try (Connection conn = ds.getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                known = updateFeedPaused(conn, feedName, partitionName, paused, reason);
                Varde.Pusher pusher = varde.on(conn);
                if (known) {
                    String detail = reason == null ? PAUSED_BY : PAUSED_BY + ": " + reason;
                    insertFeedHistory(conn, feedName, partitionName, paused ? "PAUSE" : "RESUME", detail);
                    if (!paused) {
                        woken = pushFeedPolls(conn, pusher, feedName, partitionName);
                    }
                }
                conn.commit();
                pusher.afterCommit();
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException e) {
                    t.addSuppressed(e);
                }
                throw t;
            } finally {
                conn.setAutoCommit(autoCommit);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to " + (paused ? "pause" : "resume") + " feed " + feedName, e);
        }
        if (woken) {
            runPollsNow(varde, feedName, partitionName);
        }
        return known;
    }

    private static boolean updateFeedPaused(
        Connection conn, String feedName, @Nullable String partitionName, boolean paused, @Nullable String reason
    ) throws SQLException {
        String sql = partitionName == null
            ? """
                UPDATE varde.feed
                   SET paused = ?, paused_at = CASE WHEN ? THEN now() END, paused_reason = ?, paused_by = ?,
                       updated_at = now()
                 WHERE feed_name = ?
                """
            : """
                UPDATE varde.feed_partition
                   SET paused = ?, paused_at = CASE WHEN ? THEN now() END, paused_reason = ?, paused_by = ?,
                       version = version + 1, updated_at = now()
                 WHERE feed_name = ? AND partition_name = ? AND replay_id = ''
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setBoolean(1, paused);
            ps.setBoolean(2, paused);
            ps.setString(3, paused ? reason : null);
            ps.setString(4, paused ? PAUSED_BY : null);
            ps.setString(5, feedName);
            if (partitionName != null) {
                ps.setString(6, partitionName);
            }
            return ps.executeUpdate() > 0;
        }
    }

    /** Pushes a poll for each partition that may run; one that has a poll waiting keeps just that. */
    private static boolean pushFeedPolls(
        Connection conn, Varde.Pusher pusher, String feedName, @Nullable String partitionName
    ) throws SQLException {
        String sql = """
            SELECT p.partition_name
              FROM varde.feed_partition p
              JOIN varde.feed f ON f.feed_name = p.feed_name
             WHERE p.feed_name = ? AND p.replay_id = '' AND (?::text IS NULL OR p.partition_name = ?)
               AND NOT f.paused AND NOT p.paused AND NOT p.completed
               AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.name = ?)
            """;
        List<TaskDraft<String>> polls = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setString(1, feedName);
            ps.setString(2, partitionName);
            ps.setString(3, partitionName);
            ps.setString(4, FEED_TOPIC_PREFIX + feedName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    polls.add(TaskDraft.builderInternal(FEED_TOPIC_PREFIX + feedName, STRING_TYPE, rs.getString(1))
                        .coalesce().build());
                }
            }
        }
        pusher.pushAll(polls);
        return !polls.isEmpty();
    }

    /** Pulls forward polls that were scheduled for later, as a paused partition's is. */
    private static void runPollsNow(Varde varde, String feedName, @Nullable String partitionName) {
        try {
            varde.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT).runNow(
                VardeAdmin.Selector.builder(FEED_TOPIC_PREFIX + feedName).identifier(partitionName).limit(10_000).build());
        } catch (RuntimeException e) {
            // The feed is resumed all the same, and is polled when its polls are due
            log.warn("Resumed feed '{}', but could not run its polls at once", feedName, e);
        }
    }

    private static void insertFeedHistory(
        Connection conn, String feedName, @Nullable String partitionName, String action, String detail
    ) throws SQLException {
        String sql = "INSERT INTO varde.feed_history (feed_name, partition_name, action, detail) VALUES (?, ?, ?, ?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setString(1, feedName);
            ps.setString(2, partitionName);
            ps.setString(3, action);
            ps.setString(4, detail);
            ps.executeUpdate();
        }
    }

    static List<ScheduleRow> listSchedules(DataSource ds) {
        String sql = """
            SELECT name, topic_name, identifier, cron_expr, interval_ms, zone_id,
                   paused, next_fire_at, last_fired_at, updated_at
              FROM varde.schedule
             ORDER BY name ASC
             LIMIT 500
            """;
        List<ScheduleRow> rows = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long rawInterval = rs.getLong(5);
                    Long intervalMs = rs.wasNull() ? null : rawInterval;
                    Timestamp lastFired = rs.getTimestamp(9);
                    rows.add(new ScheduleRow(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getString(3),
                        rs.getString(4),
                        intervalMs,
                        rs.getString(6),
                        rs.getBoolean(7),
                        rs.getTimestamp(8).toInstant(),
                        lastFired != null ? lastFired.toInstant() : null,
                        rs.getTimestamp(10).toInstant()
                    ));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list schedules", e);
        }
    }

    /**
     * Resuming skips the times that passed while the schedule was paused, as {@code VardeScheduler.resume} does. An
     * overdue fixed rate moves to its next slot here; an overdue cron schedule gets the {@code epoch} marker, and the
     * scheduler works out its next time after {@code updated_at} (this module cannot evaluate cron).
     */
    static boolean setSchedulePaused(DataSource ds, String name, boolean paused) {
        String sql = paused
            ? "UPDATE varde.schedule SET paused = true, updated_at = now() WHERE name = ?"
            : """
                UPDATE varde.schedule
                   SET paused = false,
                       next_fire_at = CASE
                           WHEN NOT paused OR next_fire_at > now() THEN next_fire_at
                           WHEN interval_ms IS NULL THEN 'epoch'::timestamptz
                           ELSE next_fire_at + interval '1 millisecond' * (interval_ms
                               * (floor(extract(epoch FROM now() - next_fire_at) * 1000 / interval_ms) + 1))
                       END,
                       updated_at = now()
                 WHERE name = ?
                """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setString(1, name);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new VardeException("Failed to update schedule pause state", e);
        }
    }

    private static FlowRunRow readFlowRun(ResultSet rs) throws SQLException {
        Object parentObj = rs.getObject(8);
        Timestamp fin = rs.getTimestamp(13);
        return new FlowRunRow(
            rs.getObject(1).toString(),
            rs.getString(2),
            rs.getString(3),
            flowStatusName(rs.getShort(4)),
            rs.getInt(5),
            rs.getInt(6),
            rs.getInt(7),
            parentObj != null ? parentObj.toString() : null,
            rs.getBoolean(9),
            rs.getString(10),
            rs.getTimestamp(11).toInstant(),
            rs.getTimestamp(12).toInstant(),
            fin != null ? fin.toInstant() : null
        );
    }

    private static FeedSummaryRow readFeedSummary(ResultSet rs) throws SQLException {
        Timestamp polled = rs.getTimestamp(9);
        Timestamp moved = rs.getTimestamp(10);
        return new FeedSummaryRow(
            rs.getString(1),
            rs.getBoolean(2),
            rs.getInt(3),
            rs.getInt(4),
            rs.getInt(5),
            rs.getInt(6),
            rs.getLong(7),
            rs.getLong(8),
            polled != null ? polled.toInstant() : null,
            moved != null ? moved.toInstant() : null,
            rs.getTimestamp(11).toInstant()
        );
    }

    private static @Nullable String decodeTextPreview(byte @Nullable [] bytes, @Nullable String contentType) {
        if (bytes == null) {
            return null;
        }
        if (bytes.length == 0) {
            return "";
        }
        if (contentType != null && (contentType.contains("json") || contentType.contains("text")
            || contentType.contains("xml") || contentType.equals("string"))) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        // Heuristic: check for NUL bytes to avoid dumping binary blobs
        for (byte b : bytes) {
            if (b == 0) {
                return "<binary " + bytes.length + " bytes>";
            }
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    static @Nullable Integer parseFlowStatusCode(@Nullable String status) {
        if (status == null || status.isBlank()) {
            return null;
        }
        return switch (status.toUpperCase(java.util.Locale.ROOT)) {
            case "RUNNING" -> 0;
            case "WAITING" -> 1;
            case "COMPENSATING" -> 2;
            case "COMPLETED" -> 3;
            case "FAILED" -> 4;
            case "CANCELLED" -> 5;
            case "TERMINATED" -> 6;
            case "STUCK" -> 7;
            case "COMPENSATION_FAILED" -> 8;
            default -> throw new IllegalArgumentException("Unknown flow status: " + status);
        };
    }

    private static String flowStatusName(short code) {
        return switch (code) {
            case 0 -> "RUNNING";
            case 1 -> "WAITING";
            case 2 -> "COMPENSATING";
            case 3 -> "COMPLETED";
            case 4 -> "FAILED";
            case 5 -> "CANCELLED";
            case 6 -> "TERMINATED";
            case 7 -> "STUCK";
            case 8 -> "COMPENSATION_FAILED";
            default -> "UNKNOWN_" + code;
        };
    }

    private static String flowEventKindName(short code) {
        return switch (code) {
            case 0 -> "STEP";
            case 1 -> "TRANSACT";
            case 2 -> "TIMER";
            case 3 -> "SIGNAL";
            case 4 -> "NOW";
            case 5 -> "UUID";
            case 6 -> "RANDOM";
            case 7 -> "CHILD_START";
            case 8 -> "CHILD_DONE";
            case 9 -> "PARALLEL";
            case 10 -> "VERSION";
            case 11 -> "COMPENSATION";
            case 12 -> "WAIT_ANY";
            case 13 -> "STATE";
            default -> "KIND_" + code;
        };
    }

    private static String flowEventStatusName(short code) {
        return switch (code) {
            case 0 -> "OK";
            case 1 -> "FAILED";
            case 2 -> "SKIPPED";
            case 3 -> "TIMED_OUT";
            default -> "STATUS_" + code;
        };
    }

    private static String feedReplayStatusName(short code) {
        return switch (code) {
            case 0 -> "RUNNING";
            case 1 -> "COMPLETED";
            case 2 -> "CANCELLED";
            default -> "STATUS_" + code;
        };
    }

    /** Metadata-only dead-letter query for the UI (skips detoasting/transferring bytea payloads and jsonb headers). */
    static List<UiJson.DeadLetterRow> listDeadLetterSummaries(DataSource dataSource, String topic, int limit) {
        String sql = """
            SELECT d.task_id, d.identifier, d.failures, d.dead_at, d.last_error
            FROM varde.dead_letter d
            JOIN varde.topic t ON t.id = d.topic_id
            WHERE t.name = ?
            ORDER BY d.dead_at DESC
            LIMIT ?
            """;
        List<UiJson.DeadLetterRow> rows = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setString(1, topic);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(new UiJson.DeadLetterRow(
                        rs.getLong(1),
                        rs.getString(2),
                        rs.getInt(3),
                        rs.getTimestamp(4).toInstant(),
                        rs.getString(5)
                    ));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list dead letters", e);
        }
    }

    /** Single aggregate SQL query on one connection — zero N+1 or nested pool checkouts. */
    static List<UiJson.TopicRow> listTopicSummaries(DataSource dataSource) {
        List<UiJson.TopicRow> rows = new ArrayList<>();
        String sql = """
            SELECT t.name,
                   t.ordering,
                   COALESCE(rq.ready, 0) AS ready,
                   COALESCE(rq.active, 0) AS active,
                   COALESCE(rq.scheduled, 0) AS scheduled,
                   COALESCE(rq.suspended, 0) AS suspended,
                   COALESCE(dl.dead_letter, 0) AS dead_letter,
                   t.paused_at IS NOT NULL AS paused
            FROM varde.topic t
            LEFT JOIN (
                SELECT topic_id,
                       count(*) FILTER (WHERE state = 0) AS ready,
                       count(*) FILTER (WHERE state = 1) AS active,
                       count(*) FILTER (WHERE state = 2) AS scheduled,
                       count(*) FILTER (WHERE state = 3) AS suspended
                FROM varde.run_queue
                GROUP BY topic_id
            ) rq ON rq.topic_id = t.id
            LEFT JOIN (
                SELECT topic_id, count(*) AS dead_letter
                FROM varde.dead_letter
                GROUP BY topic_id
            ) dl ON dl.topic_id = t.id
            ORDER BY t.name ASC
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String ordering = Ordering.fromCode(rs.getShort(2)).name();
                    rows.add(new UiJson.TopicRow(
                        name,
                        ordering,
                        rs.getLong(3),
                        rs.getLong(4),
                        rs.getLong(5),
                        rs.getLong(6),
                        rs.getLong(7),
                        rs.getBoolean(8)
                    ));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list topics", e);
        }
    }
}
