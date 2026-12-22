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
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Read/admin SQL queries for {@link VardeUiServer} covering core inspection extras (payloads)
 * and optional modules ({@code varde-flow}, {@code varde-feed}, {@code varde-recurring}) without requiring
 * compile-time dependencies on those modules.
 */
final class UiQueries {

    private static final int QUERY_TIMEOUT_SECONDS = 5;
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

    static @Nullable TaskPayload loadTaskPayload(DataSource ds, long taskId) {
        String sql = """
            SELECT t.content_type, COALESCE(octet_length(t.payload), 0) AS payload_len,
                   substring(t.payload FROM 1 FOR ?) AS payload_slice, t.headers::text AS headers_json,
                   t.priority, t.run_at, n.name AS locked_by
              FROM (
                  SELECT content_type, payload, headers, priority, run_at, node_id FROM varde.run_queue WHERE task_id = ?
                  UNION ALL
                  SELECT content_type, payload, headers, NULL, NULL, NULL FROM varde.task_outcome WHERE task_id = ? AND outcome > 0
              ) t
              LEFT JOIN varde.node n ON n.id = t.node_id
             LIMIT 1
            """;
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            ps.setInt(1, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setLong(2, taskId);
            ps.setLong(3, taskId);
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

    /** Metadata-only dead-letter query for the UI (skips detoasting/transferring bytea payloads and jsonb headers). */
    static List<UiJson.DeadLetterRow> listDeadLetterSummaries(DataSource dataSource, String topic, int limit) {
        String sql = """
            SELECT o.task_id, o.identifier, o.failures, o.completed_at, o.last_error
            FROM varde.task_outcome o
            JOIN varde.topic t ON t.id = o.topic_id
            WHERE t.name = ? AND o.outcome = 6
            ORDER BY o.completed_at DESC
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
                       count(*) FILTER (WHERE stage = 0 AND node_id IS NULL) AS ready,
                       count(*) FILTER (WHERE node_id IS NOT NULL) AS active,
                       count(*) FILTER (WHERE stage = 2) AS scheduled,
                       count(*) FILTER (WHERE stage = 3) AS suspended
                FROM varde.run_queue
                GROUP BY topic_id
            ) rq ON rq.topic_id = t.id
            LEFT JOIN (
                SELECT topic_id, count(*) AS dead_letter
                FROM varde.task_outcome
                WHERE outcome = 6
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
