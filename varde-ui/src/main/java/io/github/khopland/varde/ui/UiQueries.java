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
import java.util.UUID;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Read/admin SQL queries for {@link VardeUiServer} covering core inspection extras (payloads, batches)
 * and optional modules ({@code varde-flow}, {@code varde-feed}, {@code varde-recurring}) without requiring
 * compile-time dependencies on those modules.
 */
final class UiQueries {

    private static final int QUERY_TIMEOUT_SECONDS = 5;
    private static final int MAX_PAYLOAD_PREVIEW_BYTES = 64 * 1024;

    private UiQueries() {}

    record Capabilities(boolean flow, boolean feed, boolean recurring, boolean writable, boolean flowAdmin) {}

    record FlowWorkflowCountsRow(String workflow, Map<String, Long> counts) {}

    record TaskPayload(
        String contentType,
        @Nullable String payloadText,
        int payloadBytes,
        boolean payloadTruncated,
        String headersJson,
        @Nullable Long batchId,
        @Nullable Integer priority,
        @Nullable Instant runAt,
        @Nullable String lockedBy,
        List<CheckpointRow> checkpoints
    ) {}

    record CheckpointRow(int seq, String name, @Nullable String valueType, String contentType, Instant createdAt) {}

    record BatchSummaryRow(
        long batchId,
        Instant createdAt,
        @Nullable Instant finishedAt,
        @Nullable String result,
        int total,
        int pending,
        int succeeded,
        int filtered,
        int cancelled,
        int expired,
        int discarded,
        int deadLettered,
        @Nullable Long onCompleted,
        @Nullable Long onExhausted,
        @Nullable Long onDiscarded,
        @Nullable Long onCancelled
    ) {}

    record BatchChildRow(
        long taskId,
        String topic,
        String identifier,
        String state,
        int failures,
        Instant createdAt,
        @Nullable Instant completedAt,
        @Nullable String lastError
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

    static Capabilities detectCapabilities(DataSource ds, String schema, boolean writable) {
        return detectCapabilities(ds, schema, writable, false);
    }

    static Capabilities detectCapabilities(DataSource ds, String schema, boolean writable, boolean flowAdmin) {
        String sql = """
            SELECT
              to_regclass(? || '.flow_run') IS NOT NULL AS has_flow,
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
                    return new Capabilities(rs.getBoolean(1), rs.getBoolean(2), rs.getBoolean(3), writable, flowAdmin);
                }
            }
            return new Capabilities(false, false, false, writable, flowAdmin);
        } catch (SQLException e) {
            throw new VardeException("Failed to detect UI capabilities", e);
        }
    }

    static @Nullable TaskPayload loadTaskPayload(DataSource ds, long taskId, Instant createdAt, boolean hasFlow) {
        String sql = """
            SELECT COALESCE(b.content_type, d.content_type) AS content_type,
                   COALESCE(octet_length(b.payload), octet_length(d.payload), 0) AS payload_len,
                   COALESCE(substring(b.payload FROM 1 FOR ?), substring(d.payload FROM 1 FOR ?)) AS payload_slice,
                   COALESCE(b.headers, d.headers)::text AS headers_json,
                   COALESCE(q.batch_id, d.batch_id) AS batch_id,
                   q.priority AS priority,
                   q.run_at AS run_at,
                   n.name AS locked_by
              FROM (SELECT ?::bigint AS id, ?::timestamptz AS created_at) t
              LEFT JOIN varde.task_body b ON b.created_at = t.created_at AND b.id = t.id
              LEFT JOIN varde.run_queue q ON q.task_id = t.id
              LEFT JOIN varde.node n ON n.id = q.node_id
              LEFT JOIN varde.dead_letter d ON d.task_id = t.id
             WHERE b.id IS NOT NULL OR q.task_id IS NOT NULL OR d.task_id IS NOT NULL
            """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setInt(1, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setInt(2, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setLong(3, taskId);
            ps.setTimestamp(4, Timestamp.from(createdAt));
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
                long rawBatchId = rs.getLong(5);
                Long batchId = rs.wasNull() ? null : rawBatchId;
                int rawPriority = rs.getInt(6);
                Integer priority = rs.wasNull() ? null : rawPriority;
                Timestamp rawRunAt = rs.getTimestamp(7);
                Instant runAt = rawRunAt != null ? rawRunAt.toInstant() : null;
                String lockedBy = rs.getString(8);
                boolean truncated = totalBytes > MAX_PAYLOAD_PREVIEW_BYTES;
                String text = decodeTextPreview(slice, contentType);
                List<CheckpointRow> checkpoints = hasFlow ? loadCheckpoints(conn, taskId) : List.of();
                return new TaskPayload(
                    contentType,
                    text,
                    totalBytes,
                    truncated,
                    headersJson != null ? headersJson : "{}",
                    batchId,
                    priority,
                    runAt,
                    lockedBy,
                    checkpoints
                );
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to load task payload", e);
        }
    }

    private static List<CheckpointRow> loadCheckpoints(Connection conn, long taskId) throws SQLException {
        String sql = """
            SELECT seq, name, value_type, content_type, created_at
              FROM varde.flow_checkpoint
             WHERE task_id = ?
             ORDER BY seq ASC
            """;
        List<CheckpointRow> rows = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(new CheckpointRow(
                        rs.getInt(1),
                        rs.getString(2),
                        rs.getString(3),
                        rs.getString(4),
                        rs.getTimestamp(5).toInstant()
                    ));
                }
            }
        }
        return rows;
    }

    static List<BatchSummaryRow> listBatches(DataSource ds, int limit) {
        String sql = """
            SELECT id, created_at, finished_at, result, total, pending, succeeded, filtered,
                   cancelled, expired, discarded, dead_lettered,
                   on_completed, on_exhausted, on_discarded, on_cancelled
              FROM varde.batch
             ORDER BY created_at DESC, id DESC
             LIMIT ?
            """;
        List<BatchSummaryRow> rows = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(readBatchRow(rs));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list batches", e);
        }
    }

    static @Nullable BatchSummaryRow findBatch(DataSource ds, long batchId) {
        String sql = """
            SELECT id, created_at, finished_at, result, total, pending, succeeded, filtered,
                   cancelled, expired, discarded, dead_lettered,
                   on_completed, on_exhausted, on_discarded, on_cancelled
              FROM varde.batch
             WHERE id = ?
            """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setLong(1, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? readBatchRow(rs) : null;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to find batch", e);
        }
    }

    static List<BatchChildRow> listBatchChildren(DataSource ds, long batchId, int limit) {
        String sql = """
            SELECT v.id, v.topic, v.identifier, v.state, v.failures, v.created_at, v.completed_at, v.last_error
              FROM varde.task_view v
             WHERE v.id IN (
                 SELECT task_id FROM varde.run_queue WHERE batch_id = ?
                 UNION ALL
                 SELECT task_id FROM varde.dead_letter WHERE batch_id = ?
             )
             ORDER BY v.id ASC
             LIMIT ?
            """;
        List<BatchChildRow> rows = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setLong(1, batchId);
            ps.setLong(2, batchId);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp comp = rs.getTimestamp(7);
                    rows.add(new BatchChildRow(
                        rs.getLong(1),
                        rs.getString(2),
                        rs.getString(3),
                        rs.getString(4),
                        rs.getInt(5),
                        rs.getTimestamp(6).toInstant(),
                        comp != null ? comp.toInstant() : null,
                        rs.getString(8)
                    ));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list batch children", e);
        }
    }

    static List<FlowWorkflowCountsRow> listFlowCounts(DataSource ds) {
        String sql = """
            SELECT workflow_name, status, COUNT(*)
              FROM varde.flow_run
             GROUP BY workflow_name, status
             ORDER BY workflow_name ASC, status ASC
            """;
        Map<String, Map<String, Long>> byWorkflow = new LinkedHashMap<>();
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
              FROM varde.flow_run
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
              FROM varde.flow_run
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
                SELECT generation, branch_path, seq, kind, name, status, attempt, value_type,
                       content_type, substring(payload FROM 1 FOR ?), error_json::text, duration_ms, created_at
                  FROM varde.flow_event
                 WHERE run_id = ?
                 ORDER BY generation ASC, branch_path ASC, seq ASC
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
                SELECT state_key, content_type, substring(payload FROM 1 FOR ?), updated_at
                  FROM varde.flow_state
                 WHERE run_id = ?
                 ORDER BY state_key ASC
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
                SELECT id, signal_name, dedup_key, content_type, substring(payload FROM 1 FOR ?),
                       received_at, consumed_at, consumed_seq
                  FROM varde.flow_signal
                 WHERE run_id = ?
                 ORDER BY id DESC
                 LIMIT 200
                """;
            try (PreparedStatement ps = conn.prepareStatement(sigSql)) {
                ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
                ps.setInt(1, 8192);
                ps.setObject(2, runId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Timestamp consumed = rs.getTimestamp(7);
                        int rawSeq = rs.getInt(8);
                        Integer consumedSeq = rs.wasNull() ? null : rawSeq;
                        signals.add(new FlowSignalRow(
                            rs.getLong(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4),
                            decodeTextPreview(rs.getBytes(5), rs.getString(4)),
                            rs.getTimestamp(6).toInstant(),
                            consumed != null ? consumed.toInstant() : null,
                            consumedSeq
                        ));
                    }
                }
            }

            List<FlowRunRow> children = new ArrayList<>();
            String childSql = """
                SELECT id, workflow_name, business_key, status, workflow_version, generation,
                       failed_activations, parent_run_id, cancel_requested, error_json::text,
                       created_at, updated_at, finished_at
                  FROM varde.flow_run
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

    static List<FeedSummaryRow> listFeeds(DataSource ds) {
        String sql = """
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
                   GROUP BY feed_name
              ) p ON p.feed_name = f.feed_name
             ORDER BY f.feed_name ASC
            """;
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
        String summarySql = """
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
                   WHERE feed_name = ?
                   GROUP BY feed_name
              ) p ON p.feed_name = f.feed_name
             WHERE f.feed_name = ?
            """;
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
                 WHERE feed_name = ?
                 ORDER BY partition_name ASC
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
                SELECT id, partition_name, from_cursor, to_cursor, current_cursor, status,
                       items_replayed, created_at, finished_at
                  FROM varde.feed_replay
                 WHERE feed_name = ?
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

    static boolean setFeedPaused(DataSource ds, String feedName, boolean paused) {
        String sql = "UPDATE varde.feed SET paused = ?, updated_at = now() WHERE feed_name = ?";
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setBoolean(1, paused);
            ps.setString(2, feedName);
            int updated = ps.executeUpdate();
            if (updated > 0) {
                insertFeedHistory(conn, feedName, null, paused ? "pause" : "resume", "via UI");
                return true;
            }
            return false;
        } catch (SQLException e) {
            throw new VardeException("Failed to update feed pause state", e);
        }
    }

    static boolean setFeedPartitionPaused(DataSource ds, String feedName, String partitionName, boolean paused) {
        String sql = """
            UPDATE varde.feed_partition
               SET paused = ?, updated_at = now()
             WHERE feed_name = ? AND partition_name = ?
            """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setBoolean(1, paused);
            ps.setString(2, feedName);
            ps.setString(3, partitionName);
            int updated = ps.executeUpdate();
            if (updated > 0) {
                insertFeedHistory(conn, feedName, partitionName, paused ? "pause_partition" : "resume_partition", "via UI");
                return true;
            }
            return false;
        } catch (SQLException e) {
            throw new VardeException("Failed to update partition pause state", e);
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

    static boolean setSchedulePaused(DataSource ds, String name, boolean paused) {
        String sql = "UPDATE varde.schedule SET paused = ?, updated_at = now() WHERE name = ?";
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setBoolean(1, paused);
            ps.setString(2, name);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new VardeException("Failed to update schedule pause state", e);
        }
    }

    private static BatchSummaryRow readBatchRow(ResultSet rs) throws SQLException {
        Timestamp fin = rs.getTimestamp(3);
        short rawRes = rs.getShort(4);
        String result = rs.wasNull() ? null : batchResultName(rawRes);
        return new BatchSummaryRow(
            rs.getLong(1),
            rs.getTimestamp(2).toInstant(),
            fin != null ? fin.toInstant() : null,
            result,
            rs.getInt(5),
            rs.getInt(6),
            rs.getInt(7),
            rs.getInt(8),
            rs.getInt(9),
            rs.getInt(10),
            rs.getInt(11),
            rs.getInt(12),
            nullableLong(rs, 13),
            nullableLong(rs, 14),
            nullableLong(rs, 15),
            nullableLong(rs, 16)
        );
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

    private static @Nullable Long nullableLong(ResultSet rs, int index) throws SQLException {
        long v = rs.getLong(index);
        return rs.wasNull() ? null : v;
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

    private static String batchResultName(short code) {
        return switch (code) {
            case 1 -> "COMPLETED";
            case 2 -> "EXHAUSTED";
            case 3 -> "DISCARDED";
            case 4 -> "CANCELLED";
            default -> "UNKNOWN_" + code;
        };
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
}
