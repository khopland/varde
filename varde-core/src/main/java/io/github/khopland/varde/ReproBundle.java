package io.github.khopland.varde;

import io.github.khopland.varde.ReproJson.Arr;
import io.github.khopland.varde.ReproJson.Obj;
import io.github.khopland.varde.ReproJson.Str;
import io.github.khopland.varde.ReproJson.Value;
import io.github.khopland.varde.engine.VersionedCodec;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Self-contained, human-diffable JSON snapshot of a production task or workflow run ({@code .varde-repro.json}),
 * exported by {@link VardeAdmin#exportRepro} or {@code WorkflowAdmin.exportRepro} and replayed locally in JUnit.
 */
public record ReproBundle(
    int version,
    Kind kind,
    Instant exportedAt,
    Instant dbClock,
    RedactionInfo redaction,
    @Nullable TaskData task,
    @Nullable WorkflowData workflow
) {
    public static final String FORMAT = "varde-repro";
    public static final int CURRENT_VERSION = 1;

    public ReproBundle {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(exportedAt, "exportedAt");
        Objects.requireNonNull(dbClock, "dbClock");
        Objects.requireNonNull(redaction, "redaction");
        if (version != CURRENT_VERSION) {
            throw new IllegalArgumentException("Unsupported repro bundle version: " + version);
        }
        if (kind == Kind.TASK && task == null) {
            throw new IllegalArgumentException("Task repro bundle must include task data");
        }
        if (kind == Kind.WORKFLOW && workflow == null) {
            throw new IllegalArgumentException("Workflow repro bundle must include workflow data");
        }
    }

    public enum Kind {
        TASK,
        WORKFLOW
    }

    /** Audit record of what redaction ran when this bundle was exported. */
    public record RedactionInfo(String profile, List<String> redactedPaths) {
        public RedactionInfo {
            Checks.notBlank(profile, "profile");
            redactedPaths = List.copyOf(redactedPaths);
        }
    }

    /**
     * A serialized payload or journal value. JSON payloads are stored as a parsed {@link ReproJson.Value} tree so
     * redactors can scrub fields and git diffs stay readable; text is stored verbatim; binary payloads are base64-encoded
     * when {@link ReproOptions#includeBinary()} is true, or marked {@code redacted = true}.
     */
    public record StoredValue(
        @Nullable String type,
        String contentType,
        @Nullable Value json,
        @Nullable String text,
        @Nullable String base64,
        boolean redacted
    ) {
        public StoredValue {
            Checks.notBlank(contentType, "contentType");
        }

        /** Encodes raw stored bytes into a {@link StoredValue}, applying {@code options.redactor()}. */
        public static StoredValue fromBytes(
            @Nullable String type,
            String contentType,
            byte @Nullable [] bytes,
            String jsonPath,
            ReproOptions options,
            List<String> redactedPaths
        ) {
            if (bytes == null || "null".equals(contentType) || "empty".equals(contentType)) {
                return new StoredValue(type, contentType, null, null, null, false);
            }
            String format = VersionedCodec.format(contentType);
            if ("json".equals(format)) {
                String raw = new String(bytes, StandardCharsets.UTF_8);
                try {
                    Value parsed = ReproJson.parse(raw);
                    Value scrubbed = options.redactor().redactValue(jsonPath, parsed, redactedPaths);
                    return new StoredValue(type, contentType, scrubbed, null, null, false);
                } catch (IllegalArgumentException ignored) {
                    // Fall through to text if payload is not valid JSON
                }
            }
            if ("text".equals(format) || format.startsWith("text/")) {
                String raw = new String(bytes, StandardCharsets.UTF_8);
                Value scrubbed = options.redactor().redactValue(jsonPath, new Str(raw), redactedPaths);
                return new StoredValue(type, contentType, null, scrubbed.asString(), null, false);
            }
            if (!options.includeBinary()) {
                redactedPaths.add(jsonPath);
                return new StoredValue(type, contentType, null, null, null, true);
            }
            return new StoredValue(type, contentType, null, null, Base64.getEncoder().encodeToString(bytes), false);
        }

        /** Converts this value back to the raw bytes expected by {@link PayloadCodec} and Varde's journal. */
        public byte @Nullable [] toBytes() {
            if (redacted) {
                return null;
            }
            if ("null".equals(contentType) || "empty".equals(contentType)) {
                return new byte[0];
            }
            if (json != null) {
                return ReproJson.write(json).getBytes(StandardCharsets.UTF_8);
            }
            if (text != null) {
                return text.getBytes(StandardCharsets.UTF_8);
            }
            if (base64 != null) {
                return Base64.getDecoder().decode(base64);
            }
            return null;
        }
    }

    /** Captured production state of a single task from {@code run_queue} or {@code task_outcome}. */
    public record TaskData(
        long taskId,
        String topic,
        String identifier,
        String state,
        @Nullable Integer priority,
        int claims,
        int failures,
        Instant createdAt,
        @Nullable Instant runAt,
        @Nullable Instant expiresAt,
        @Nullable Instant completedAt,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Long batchId,
        @Nullable String lastError,
        @Nullable StoredValue payload,
        Map<String, String> headers,
        Map<String, String> systemMeta,
        List<VardeAdmin.AttemptError> attemptErrors,
        List<VardeAdmin.TaskSummary> lineage
    ) {
        public TaskData {
            headers = copyMap(headers);
            systemMeta = copyMap(systemMeta);
            attemptErrors = List.copyOf(attemptErrors);
            lineage = List.copyOf(lineage);
        }
    }

    /** Captured error of a workflow run. */
    public record ErrorData(String type, @Nullable String message, @Nullable String stackTrace) {}

    /** One entry from a workflow run's journal. */
    public record JournalEntryData(
        String path,
        String kind,
        String status,
        Instant at,
        int durationMs,
        @Nullable String name,
        @Nullable String ref,
        @Nullable StoredValue value
    ) {}

    /** A queued message waiting in {@code workflow.<name>} for this run at export time. */
    public record WaitingMessageData(
        long taskId,
        Instant createdAt,
        List<JournalEntryData> entries
    ) {
        public WaitingMessageData {
            entries = List.copyOf(entries);
        }
    }

    /** Captured production state of a workflow run from {@code workflow_run} and waiting queue messages. */
    public record WorkflowData(
        UUID runId,
        String workflowName,
        String businessKey,
        String status,
        long revision,
        int generation,
        int workflowVersion,
        @Nullable UUID parentRunId,
        @Nullable String parentWorkflow,
        @Nullable Instant startsAt,
        Instant createdAt,
        Instant updatedAt,
        boolean cancelRequested,
        @Nullable String cancelReason,
        @Nullable ErrorData error,
        StoredValue input,
        @Nullable StoredValue output,
        List<JournalEntryData> journal,
        List<WaitingMessageData> waitingMessages,
        Map<String, String> headers
    ) {
        public WorkflowData {
            headers = copyMap(headers);
            journal = List.copyOf(journal);
            waitingMessages = List.copyOf(waitingMessages);
        }
    }

    /** Suggested download filename, e.g. {@code orders-4711.varde-repro.json}. */
    public String suggestedFileName() {
        String raw = switch (kind) {
            case TASK -> Objects.requireNonNull(task).topic() + "-" + task.taskId();
            case WORKFLOW -> Objects.requireNonNull(workflow).workflowName() + "-" + workflow.businessKey();
        };
        String safe = raw.replaceAll("[^A-Za-z0-9._-]+", "_");
        return safe.substring(0, Math.min(safe.length(), 100)) + ".varde-repro.json";
    }

    /** Serializes this bundle to pretty-printed JSON. */
    public String toJson() {
        Obj.Builder root = Obj.builder()
            .put("format", FORMAT)
            .put("version", version)
            .put("kind", kind.name().toLowerCase(java.util.Locale.ROOT))
            .put("exportedAt", exportedAt.toString())
            .put("dbClock", dbClock.toString())
            .put("redaction", Obj.builder()
                .put("profile", redaction.profile())
                .put("redactedPaths", new Arr(redaction.redactedPaths().stream().<Value>map(Str::new).toList()))
                .build())
            .put("task", task == null ? null : encodeTask(task))
            .put("workflow", workflow == null ? null : encodeWorkflow(workflow));
        return ReproJson.writePretty(root.build());
    }

    /** Parses a bundle from JSON text. */
    public static ReproBundle fromJson(String json) {
        Obj root = ReproJson.parse(json).asObj();
        String format = root.requireString("format");
        if (!FORMAT.equals(format)) {
            throw new IllegalArgumentException("Not a Varde repro bundle: expected format '" + FORMAT + "', got '" + format + "'");
        }
        int version = root.requireInt("version");
        Kind kind = Kind.valueOf(root.requireString("kind").toUpperCase(java.util.Locale.ROOT));
        Instant exportedAt = Instant.parse(root.requireString("exportedAt"));
        Instant dbClock = Instant.parse(root.requireString("dbClock"));
        Obj redactionObj = root.objOrNull("redaction");
        RedactionInfo redaction = redactionObj == null
            ? new RedactionInfo("unknown", List.of())
            : new RedactionInfo(
                redactionObj.requireString("profile"),
                readStringList(redactionObj.arrOrNull("redactedPaths"))
            );
        Obj taskObj = root.objOrNull("task");
        Obj workflowObj = root.objOrNull("workflow");
        return new ReproBundle(
            version,
            kind,
            exportedAt,
            dbClock,
            redaction,
            taskObj == null ? null : decodeTask(taskObj),
            workflowObj == null ? null : decodeWorkflow(workflowObj)
        );
    }

    /** Reads a bundle from a file on disk. */
    public static ReproBundle fromPath(Path path) {
        Objects.requireNonNull(path, "path");
        try {
            return fromJson(Files.readString(path, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read repro bundle from " + path, e);
        }
    }

    /** Reads a bundle from a classpath resource (for example {@code "repro/order-42.varde-repro.json"}). */
    public static ReproBundle fromResource(String resourcePath) {
        Checks.notBlank(resourcePath, "resourcePath");
        String normalized = resourcePath.startsWith("/") ? resourcePath.substring(1) : resourcePath;
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        if (cl == null) {
            cl = ReproBundle.class.getClassLoader();
        }
        try (InputStream in = cl.getResourceAsStream(normalized)) {
            if (in == null) {
                throw new IllegalArgumentException("Repro bundle resource not found on classpath: " + resourcePath);
            }
            return fromJson(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read repro bundle resource: " + resourcePath, e);
        }
    }

    // ---- encoding helpers ----

    private static Obj encodeStoredValue(StoredValue v) {
        Obj.Builder b = Obj.builder()
            .put("type", v.type())
            .put("contentType", v.contentType());
        if (v.redacted()) {
            b.put("redacted", true);
        } else if (v.json() != null) {
            b.put("json", v.json());
        } else if (v.text() != null) {
            b.put("text", v.text());
        } else if (v.base64() != null) {
            b.put("base64", v.base64());
        }
        return b.build();
    }

    private static StoredValue decodeStoredValue(Obj o) {
        return new StoredValue(
            o.stringOrNull("type"),
            o.requireString("contentType"),
            o.get("json") instanceof ReproJson.Null ? null : o.get("json"),
            o.stringOrNull("text"),
            o.stringOrNull("base64"),
            o.boolOrFalse("redacted")
        );
    }

    private static Obj encodeTask(TaskData t) {
        return Obj.builder()
            .put("taskId", t.taskId())
            .put("topic", t.topic())
            .put("identifier", t.identifier())
            .put("state", t.state())
            .put("priority", t.priority())
            .put("claims", t.claims())
            .put("failures", t.failures())
            .put("createdAt", t.createdAt().toString())
            .put("runAt", t.runAt() == null ? null : t.runAt().toString())
            .put("expiresAt", t.expiresAt() == null ? null : t.expiresAt().toString())
            .put("completedAt", t.completedAt() == null ? null : t.completedAt().toString())
            .put("parentId", t.parentId())
            .put("rootId", t.rootId())
            .put("batchId", t.batchId())
            .put("lastError", t.lastError())
            .put("payload", t.payload() == null ? null : encodeStoredValue(t.payload()))
            .put("headers", encodeStringMap(t.headers()))
            .put("systemMeta", encodeStringMap(t.systemMeta()))
            .put("attemptErrors", new Arr(t.attemptErrors().stream().<Value>map(ReproBundle::encodeAttempt).toList()))
            .put("lineage", new Arr(t.lineage().stream().<Value>map(ReproBundle::encodeSummary).toList()))
            .build();
    }

    private static TaskData decodeTask(Obj o) {
        Obj payloadObj = o.objOrNull("payload");
        List<VardeAdmin.AttemptError> attempts = new ArrayList<>();
        Arr attemptsArr = o.arrOrNull("attemptErrors");
        if (attemptsArr != null) {
            for (Value item : attemptsArr.items()) {
                attempts.add(decodeAttempt(item.asObj()));
            }
        }
        List<VardeAdmin.TaskSummary> lineage = new ArrayList<>();
        Arr lineageArr = o.arrOrNull("lineage");
        if (lineageArr != null) {
            for (Value item : lineageArr.items()) {
                lineage.add(decodeSummary(item.asObj()));
            }
        }
        return new TaskData(
            o.requireLong("taskId"),
            o.requireString("topic"),
            o.requireString("identifier"),
            o.requireString("state"),
            o.intOrNull("priority"),
            o.requireInt("claims"),
            o.requireInt("failures"),
            Instant.parse(o.requireString("createdAt")),
            instantOrNull(o.stringOrNull("runAt")),
            instantOrNull(o.stringOrNull("expiresAt")),
            instantOrNull(o.stringOrNull("completedAt")),
            o.longOrNull("parentId"),
            o.longOrNull("rootId"),
            o.longOrNull("batchId"),
            o.stringOrNull("lastError"),
            payloadObj == null ? null : decodeStoredValue(payloadObj),
            decodeStringMap(o.objOrNull("headers")),
            decodeStringMap(o.objOrNull("systemMeta")),
            attempts,
            lineage
        );
    }

    private static Obj encodeAttempt(VardeAdmin.AttemptError a) {
        return Obj.builder()
            .put("attempt", a.attempt())
            .put("failedAt", a.failedAt().toString())
            .put("node", a.node())
            .put("kind", a.kind().name())
            .put("error", a.error())
            .put("trace", a.trace())
            .put("logs", a.logs().isEmpty() ? null : new Arr(a.logs().stream().<Value>map(line -> Obj.builder()
                .put("at", line.at().toString())
                .put("level", line.level())
                .put("logger", line.logger())
                .put("message", line.message())
                .build()).toList()))
            .build();
    }

    private static VardeAdmin.AttemptError decodeAttempt(Obj o) {
        Arr logs = o.arrOrNull("logs");
        return new VardeAdmin.AttemptError(
            o.requireInt("attempt"),
            Instant.parse(o.requireString("failedAt")),
            o.stringOrNull("node"),
            VardeAdmin.AttemptKind.valueOf(o.requireString("kind")),
            o.stringOrNull("error"),
            o.stringOrNull("trace"),
            logs == null ? List.of() : logs.items().stream().map(Value::asObj).map(line -> new VardeAdmin.LogLine(
                Instant.parse(line.requireString("at")), line.requireString("level"), line.requireString("logger"),
                line.requireString("message"))).toList()
        );
    }

    private static Obj encodeSummary(VardeAdmin.TaskSummary s) {
        return Obj.builder()
            .put("taskId", s.taskId())
            .put("topic", s.topic())
            .put("identifier", s.identifier())
            .put("state", s.state())
            .put("claims", s.claims())
            .put("failures", s.failures())
            .put("parentId", s.parentId())
            .put("rootId", s.rootId())
            .put("createdAt", s.createdAt().toString())
            .put("completedAt", s.completedAt() == null ? null : s.completedAt().toString())
            .put("lastError", s.lastError())
            .put("headers", encodeStringMap(s.headers()))
            .put("discardReason", s.discardReason())
            .put("discardedBy", s.discardedBy())
            .build();
    }

    private static VardeAdmin.TaskSummary decodeSummary(Obj o) {
        return new VardeAdmin.TaskSummary(
            o.requireLong("taskId"),
            o.requireString("topic"),
            o.requireString("identifier"),
            o.requireString("state"),
            o.requireInt("claims"),
            o.requireInt("failures"),
            o.longOrNull("parentId"),
            o.longOrNull("rootId"),
            Instant.parse(o.requireString("createdAt")),
            instantOrNull(o.stringOrNull("completedAt")),
            o.stringOrNull("lastError"),
            decodeStringMap(o.objOrNull("headers")),
            o.stringOrNull("discardReason"),
            o.stringOrNull("discardedBy")
        );
    }

    private static Obj encodeWorkflow(WorkflowData w) {
        return Obj.builder()
            .put("runId", w.runId().toString())
            .put("workflowName", w.workflowName())
            .put("businessKey", w.businessKey())
            .put("status", w.status())
            .put("revision", w.revision())
            .put("generation", w.generation())
            .put("workflowVersion", w.workflowVersion())
            .put("parentRunId", w.parentRunId() == null ? null : w.parentRunId().toString())
            .put("parentWorkflow", w.parentWorkflow())
            .put("startsAt", w.startsAt() == null ? null : w.startsAt().toString())
            .put("createdAt", w.createdAt().toString())
            .put("updatedAt", w.updatedAt().toString())
            .put("cancelRequested", w.cancelRequested())
            .put("cancelReason", w.cancelReason())
            .put("error", w.error() == null ? null : Obj.builder()
                .put("type", w.error().type())
                .put("message", w.error().message())
                .put("stackTrace", w.error().stackTrace())
                .build())
            .put("input", encodeStoredValue(w.input()))
            .put("output", w.output() == null ? null : encodeStoredValue(w.output()))
            .put("journal", new Arr(w.journal().stream().<Value>map(ReproBundle::encodeJournalEntry).toList()))
            .put("waitingMessages", new Arr(w.waitingMessages().stream().<Value>map(m -> Obj.builder()
                .put("taskId", m.taskId())
                .put("createdAt", m.createdAt().toString())
                .put("entries", new Arr(m.entries().stream().<Value>map(ReproBundle::encodeJournalEntry).toList()))
                .build()).toList()))
            .put("headers", encodeStringMap(w.headers()))
            .build();
    }

    private static WorkflowData decodeWorkflow(Obj o) {
        Obj errObj = o.objOrNull("error");
        ErrorData error = errObj == null ? null
            : new ErrorData(errObj.requireString("type"), errObj.stringOrNull("message"), errObj.stringOrNull("stackTrace"));
        Obj inputObj = o.objOrNull("input");
        if (inputObj == null) {
            throw new IllegalArgumentException("Workflow repro bundle is missing 'input'");
        }
        Obj outputObj = o.objOrNull("output");
        List<JournalEntryData> journal = new ArrayList<>();
        Arr journalArr = o.arrOrNull("journal");
        if (journalArr != null) {
            for (Value item : journalArr.items()) {
                journal.add(decodeJournalEntry(item.asObj()));
            }
        }
        List<WaitingMessageData> waiting = new ArrayList<>();
        Arr waitingArr = o.arrOrNull("waitingMessages");
        if (waitingArr != null) {
            for (Value item : waitingArr.items()) {
                Obj m = item.asObj();
                List<JournalEntryData> entries = new ArrayList<>();
                Arr mEntries = m.arrOrNull("entries");
                if (mEntries != null) {
                    for (Value entryVal : mEntries.items()) {
                        entries.add(decodeJournalEntry(entryVal.asObj()));
                    }
                }
                waiting.add(new WaitingMessageData(
                    m.requireLong("taskId"),
                    Instant.parse(m.requireString("createdAt")),
                    entries
                ));
            }
        }
        String parentRunId = o.stringOrNull("parentRunId");
        return new WorkflowData(
            UUID.fromString(o.requireString("runId")),
            o.requireString("workflowName"),
            o.requireString("businessKey"),
            o.requireString("status"),
            o.requireLong("revision"),
            o.requireInt("generation"),
            o.requireInt("workflowVersion"),
            parentRunId == null ? null : UUID.fromString(parentRunId),
            o.stringOrNull("parentWorkflow"),
            instantOrNull(o.stringOrNull("startsAt")),
            Instant.parse(o.requireString("createdAt")),
            Instant.parse(o.requireString("updatedAt")),
            o.boolOrFalse("cancelRequested"),
            o.stringOrNull("cancelReason"),
            error,
            decodeStoredValue(inputObj),
            outputObj == null ? null : decodeStoredValue(outputObj),
            journal,
            waiting,
            decodeStringMap(o.objOrNull("headers"))
        );
    }

    private static Obj encodeJournalEntry(JournalEntryData e) {
        return Obj.builder()
            .put("path", e.path())
            .put("kind", e.kind())
            .put("status", e.status())
            .put("at", e.at().toString())
            .put("durationMs", e.durationMs())
            .put("name", e.name())
            .put("ref", e.ref())
            .put("value", e.value() == null ? null : encodeStoredValue(e.value()))
            .build();
    }

    private static JournalEntryData decodeJournalEntry(Obj o) {
        Obj valObj = o.objOrNull("value");
        return new JournalEntryData(
            o.requireString("path"),
            o.requireString("kind"),
            o.requireString("status"),
            Instant.parse(o.requireString("at")),
            o.requireInt("durationMs"),
            o.stringOrNull("name"),
            o.stringOrNull("ref"),
            valObj == null ? null : decodeStoredValue(valObj)
        );
    }

    private static Obj encodeStringMap(Map<String, String> map) {
        Obj.Builder b = Obj.builder();
        map.forEach(b::put);
        return b.build();
    }

    private static Map<String, String> decodeStringMap(@Nullable Obj obj) {
        if (obj == null || obj.fields().isEmpty()) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>(obj.fields().size());
        obj.fields().forEach((k, v) -> {
            if (!(v instanceof ReproJson.Null)) {
                out.put(k, v.asString());
            }
        });
        return Collections.unmodifiableMap(out);
    }

    private static List<String> readStringList(@Nullable Arr arr) {
        if (arr == null || arr.items().isEmpty()) {
            return List.of();
        }
        List<String> out = new ArrayList<>(arr.items().size());
        for (Value v : arr.items()) {
            out.add(v.asString());
        }
        return out;
    }

    private static @Nullable Instant instantOrNull(@Nullable String s) {
        return s == null ? null : Instant.parse(s);
    }

    private static Map<String, String> copyMap(@Nullable Map<String, String> map) {
        if (map == null || map.isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }
}
