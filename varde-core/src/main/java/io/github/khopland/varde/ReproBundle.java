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
import org.jspecify.annotations.Nullable;

/**
 * Self-contained, human-diffable JSON snapshot of a production task ({@code .varde-repro.json}),
 * exported by {@link VardeAdmin#exportRepro} and replayed locally in JUnit.
 */
public record ReproBundle(
    int version,
    Kind kind,
    Instant exportedAt,
    Instant dbClock,
    RedactionInfo redaction,
    @Nullable TaskData task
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
    }

    public enum Kind {
        TASK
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

    /** Suggested download filename, e.g. {@code orders-4711.varde-repro.json}. */
    public String suggestedFileName() {
        String raw = switch (kind) {
            case TASK -> Objects.requireNonNull(task).topic() + "-" + task.taskId();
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
            .put("task", task == null ? null : encodeTask(task));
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
        return new ReproBundle(
            version,
            kind,
            exportedAt,
            dbClock,
            redaction,
            taskObj == null ? null : decodeTask(taskObj)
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
