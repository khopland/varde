package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.ExportOptions;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.VardeAdmin.AttemptError;
import io.github.khopland.varde.VardeAdmin.AttemptKind;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import org.jspecify.annotations.Nullable;

/**
 * Exports a task's Varde state into a {@link TaskExport} bundle and converts bundles back to engine
 * {@code system_meta} for {@link EngineTestHooks#seedExportedTask(TaskExport)}.
 */
final class AdminExport {

    private static final Sql EXPORT_TASK = Sql.load("admin/export_task");
    private static final Sql ATTEMPT_ERRORS = Sql.load("admin/attempt_errors");

    private final EngineAdmin admin;

    AdminExport(EngineAdmin admin) {
        this.admin = admin;
    }

    Optional<TaskExport> export(long taskId, ExportOptions options) {
        Objects.requireNonNull(options, "options");
        Instant exportedAt = admin.engine.now();
        Optional<TaskExport> raw = admin.tx.auto(conn -> {
            try (Db.Results results = admin.db.run(conn, List.of(
                    admin.db.sql(EXPORT_TASK).set("task", taskId),
                    admin.db.sql(ATTEMPT_ERRORS).set("task", taskId)))) {
                List<TaskExport.Builder> rows = results.list(rs -> readRow(rs, exportedAt));
                List<AttemptError> attempts = results.list(AdminExport::readAttemptError);
                if (rows.isEmpty()) {
                    return Optional.empty();
                }
                return Optional.of(rows.getFirst().attempts(attempts).build());
            }
        });
        return raw.map(bundle -> bundle.redact(options));
    }

    private static TaskExport.Builder readRow(ResultSet rs, Instant exportedAt) throws SQLException {
        long taskId = rs.getLong("task_id");
        String topic = rs.getString("topic");
        String identifier = rs.getString("identifier");
        String state = rs.getString("state");
        Instant createdAt = Db.time(rs, "created_at");
        String contentType = rs.getString("content_type");
        byte[] payload = rs.getBytes("payload");
        Map<String, String> headers = HeadersJson.decode(rs.getString("headers"));
        Map<String, String> systemMeta = HeadersJson.decode(rs.getString("system_meta"));

        short rawPriority = rs.getShort("priority");
        Integer priority = rs.wasNull() ? null : (int) rawPriority;

        String firstRun = systemMeta.get("first_run");
        String idempotencyKey = firstRun != null
            ? topic + ":" + firstRun
            : TaskExport.defaultIdempotencyKey(topic, taskId, createdAt);

        String scheduledForRaw = systemMeta.get(EncodedPusher.SCHEDULED_FOR);
        Instant scheduledFor = scheduledForRaw != null ? Instant.parse(scheduledForRaw) : null;

        String revivedFromRaw = systemMeta.get("revived_from");
        Long revivedFrom = revivedFromRaw != null ? Long.valueOf(revivedFromRaw) : null;

        BatchSummary batchSummary = systemMeta.isEmpty() ? null : BatchSummary.fromSystemMeta(systemMeta);

        return TaskExport.builder(taskId, topic, identifier, state, createdAt)
            .exportedAt(exportedAt)
            .idempotencyKey(idempotencyKey)
            .completedAt(Db.instant(rs, "completed_at"))
            .scheduledFor(scheduledFor)
            .parentId(Db.id(rs, "parent_id"))
            .rootId(Db.id(rs, "root_id"))
            .revivedFrom(revivedFrom)
            .batchId(Db.id(rs, "batch_id"))
            .batchSummary(batchSummary)
            .claims(rs.getInt("claims"))
            .failures(rs.getInt("failures"))
            .priority(priority)
            .contentType(contentType)
            .payload(payload != null ? TaskExport.EncodedValue.of(contentType, payload) : null)
            .headers(headers)
            .cursor(systemMeta.get("cursor"))
            .once(decodeOnce(systemMeta.get(OnceResults.KEY)))
            .signals(decodeSignals(systemMeta.get(Signals.KEY)))
            .lastError(rs.getString("last_error"))
            .errorSignature(rs.getString("error_signature"));
    }

    private static AttemptError readAttemptError(ResultSet rs) throws SQLException {
        return AttemptError.builder(
                rs.getInt("attempt"), Db.time(rs, "failed_at"), AttemptKind.fromCode(rs.getShort("kind")))
            .node(rs.getString("node"))
            .error(rs.getString("error"))
            .trace(rs.getString("trace"))
            .build();
    }

    static Map<String, TaskExport.OnceResult> decodeOnce(@Nullable String storedJson) {
        Map<String, String> raw = HeadersJson.decode(storedJson);
        if (raw.isEmpty()) {
            return Map.of();
        }
        Map<String, TaskExport.OnceResult> out = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            String stored = entry.getValue();
            if (stored.isEmpty()) {
                out.put(entry.getKey(), TaskExport.OnceResult.NULL_RESULT);
            } else {
                int space = stored.lastIndexOf(' ');
                if (space <= 0) {
                    throw new IllegalStateException("Malformed stored once result for step '" + entry.getKey() + "'");
                }
                String contentType = stored.substring(0, space);
                byte[] bytes = Base64.getDecoder().decode(stored.substring(space + 1));
                out.put(entry.getKey(), TaskExport.OnceResult.of(TaskExport.EncodedValue.of(contentType, bytes)));
            }
        }
        return out;
    }

    static Map<String, TaskExport.ExportedSignal> decodeSignals(@Nullable String storedJson) {
        Map<String, String> raw = HeadersJson.decode(storedJson);
        if (raw.isEmpty()) {
            return Map.of();
        }
        Map<String, TaskExport.ExportedSignal> out = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            String stored = entry.getValue();
            if (stored.isEmpty()) {
                out.put(entry.getKey(), TaskExport.ExportedSignal.timedOut());
            } else {
                int firstSpace = stored.indexOf(' ');
                if (firstSpace < 0) {
                    out.put(entry.getKey(), TaskExport.ExportedSignal.received(null));
                } else {
                    int lastSpace = stored.lastIndexOf(' ');
                    if (lastSpace <= firstSpace) {
                        throw new IllegalStateException("Malformed stored signal '" + entry.getKey() + "'");
                    }
                    String contentType = stored.substring(firstSpace + 1, lastSpace);
                    byte[] bytes = Base64.getDecoder().decode(stored.substring(lastSpace + 1));
                    out.put(entry.getKey(), TaskExport.ExportedSignal.received(TaskExport.EncodedValue.of(contentType, bytes)));
                }
            }
        }
        return out;
    }

    /** Rebuilds the {@code system_meta} map so {@link EngineTestHooks#seedExportedTask} restores full task state. */
    static Map<String, String> toSystemMeta(TaskExport export) {
        Map<String, String> meta = new LinkedHashMap<>();
        String topicPrefix = export.topic() + ":";
        if (export.idempotencyKey().startsWith(topicPrefix)) {
            meta.put("first_run", export.idempotencyKey().substring(topicPrefix.length()));
        }
        if (export.cursor() != null) {
            meta.put("cursor", export.cursor());
        }
        if (export.scheduledFor() != null) {
            meta.put(EncodedPusher.SCHEDULED_FOR, export.scheduledFor().toString());
        }
        if (export.revivedFrom() != null) {
            meta.put("revived_from", export.revivedFrom().toString());
        }
        BatchSummary summary = export.batchSummary();
        if (summary != null) {
            meta.put("batch_summary.id", Long.toString(summary.batchId()));
            meta.put("batch_summary.name", summary.name());
            meta.put("batch_summary.total", Integer.toString(summary.total()));
            meta.put("batch_summary.succeeded", Integer.toString(summary.succeeded()));
            meta.put("batch_summary.dead_lettered", Integer.toString(summary.deadLettered()));
            meta.put("batch_summary.cancelled", Integer.toString(summary.cancelled()));
            meta.put("batch_summary.filtered", Integer.toString(summary.filtered()));
            meta.put("batch_summary.expired", Integer.toString(summary.expired()));
        }
        if (!export.once().isEmpty()) {
            Map<String, String> encodedOnce = new LinkedHashMap<>();
            for (Map.Entry<String, TaskExport.OnceResult> entry : export.once().entrySet()) {
                TaskExport.EncodedValue val = entry.getValue().value();
                encodedOnce.put(entry.getKey(), val == null
                    ? ""
                    : val.contentType() + " " + Base64.getEncoder().encodeToString(val.decodeBytes()));
            }
            meta.put(OnceResults.KEY, HeadersJson.encode(encodedOnce));
        }
        if (!export.signals().isEmpty()) {
            Map<String, String> encodedSignals = new LinkedHashMap<>();
            for (Map.Entry<String, TaskExport.ExportedSignal> entry : export.signals().entrySet()) {
                TaskExport.ExportedSignal sig = entry.getValue();
                if (sig.status() == TaskExport.SignalStatus.TIMED_OUT) {
                    encodedSignals.put(entry.getKey(), "");
                } else {
                    String mark = Long.toHexString(ThreadLocalRandom.current().nextLong());
                    TaskExport.EncodedValue val = sig.value();
                    encodedSignals.put(entry.getKey(), val == null
                        ? mark
                        : mark + " " + val.contentType() + " " + Base64.getEncoder().encodeToString(val.decodeBytes()));
                }
            }
            meta.put(Signals.KEY, HeadersJson.encode(encodedSignals));
        }
        return meta;
    }
}
