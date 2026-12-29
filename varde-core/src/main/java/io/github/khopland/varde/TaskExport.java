package io.github.khopland.varde;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Self-contained, versioned snapshot of a task's Varde state exported via {@link VardeAdmin#exportTask(long)}.
 *
 * <p>Captures everything Varde owns about the task — payload (as UTF-8 text or base64 for binary), headers,
 * {@link Task#cursor() cursor}, saved {@link Task#once once} step results, {@link Task#signal signals},
 * {@link Task#scheduledFor() scheduledFor}, {@link Task#batchId() batchId}/{@link Task#batchSummary() batchSummary},
 * {@link Task#idempotencyKey() idempotencyKey}, attempt/failure counts, and recorded attempt errors — without
 * recording arbitrary outbound HTTP calls or domain database reads outside {@code task.once(...)}.
 *
 * <p>Serialize to JSON with {@link #toJson()} and parse back with {@link #fromJson(String)} (zero external JSON
 * library required). Load directly into {@code TestTask.fromExport(...)} or {@code VardeTester.seedExport(...)}
 * in {@code varde-junit} to turn a production dead letter into a deterministic regression test.
 */
public final class TaskExport {

    /** Current repro bundle format version. */
    public static final int SCHEMA_VERSION = 1;

    /** Wire encoding of an {@link EncodedValue}'s {@link EncodedValue#data()} string. */
    public enum Encoding {
        UTF_8("utf-8"),
        BASE64("base64");

        private final String wire;

        Encoding(String wire) {
            this.wire = wire;
        }

        public String wire() {
            return wire;
        }

        public static Encoding fromWire(String wire) {
            Objects.requireNonNull(wire, "wire");
            return switch (wire.toLowerCase(Locale.ROOT)) {
                case "utf-8", "utf8" -> UTF_8;
                case "base64" -> BASE64;
                default -> throw new IllegalArgumentException("Unsupported payload encoding: '" + wire + "'");
            };
        }
    }

    /**
     * Raw encoded bytes together with their {@code contentType}, stored either as readable UTF-8 text or base64.
     */
    public record EncodedValue(String contentType, Encoding encoding, String data) {
        public EncodedValue {
            contentType = Checks.notBlank(contentType, "contentType");
            Objects.requireNonNull(encoding, "encoding");
            Objects.requireNonNull(data, "data");
        }

        /**
         * Encodes {@code bytes} as readable UTF-8 when {@code contentType} is not explicitly binary and the bytes
         * are clean UTF-8 text; otherwise encodes them losslessly as base64.
         */
        public static EncodedValue of(String contentType, byte[] bytes) {
            String ct = Checks.notBlank(contentType, "contentType");
            Objects.requireNonNull(bytes, "bytes");
            if (!isBinaryContentType(ct) && isReadableUtf8(bytes)) {
                return new EncodedValue(ct, Encoding.UTF_8, new String(bytes, StandardCharsets.UTF_8));
            }
            return new EncodedValue(ct, Encoding.BASE64, Base64.getEncoder().encodeToString(bytes));
        }

        public static EncodedValue ofUtf8(String contentType, String text) {
            return new EncodedValue(contentType, Encoding.UTF_8, Objects.requireNonNull(text, "text"));
        }

        public static EncodedValue ofBase64(String contentType, byte[] bytes) {
            Objects.requireNonNull(bytes, "bytes");
            return new EncodedValue(contentType, Encoding.BASE64, Base64.getEncoder().encodeToString(bytes));
        }

        /** Decodes the stored representation back to the exact original bytes. */
        public byte[] decodeBytes() {
            return switch (encoding) {
                case UTF_8 -> data.getBytes(StandardCharsets.UTF_8);
                case BASE64 -> Base64.getDecoder().decode(data);
            };
        }

        private static boolean isBinaryContentType(String contentType) {
            String lower = contentType.toLowerCase(Locale.ROOT);
            return lower.equals("bin") || lower.equals("application/octet-stream");
        }

        private static boolean isReadableUtf8(byte[] bytes) {
            for (byte b : bytes) {
                int unsigned = b & 0xFF;
                if (unsigned < 0x20 && unsigned != '\t' && unsigned != '\n' && unsigned != '\r') {
                    return false;
                }
            }
            try {
                CharBuffer decoded = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes));
                return decoded != null;
            } catch (CharacterCodingException e) {
                return false;
            }
        }
    }

    /**
     * Saved result of one {@link Task#once} step. {@code value == null} means the step completed and returned
     * {@code null} (or {@code void}), as opposed to a step that has not run yet.
     */
    public record OnceResult(@Nullable EncodedValue value) {
        /** A step that ran and produced {@code null} or {@code void}. */
        public static final OnceResult NULL_RESULT = new OnceResult(null);

        public static OnceResult of(EncodedValue value) {
            return new OnceResult(Objects.requireNonNull(value, "value"));
        }

        public boolean isNull() {
            return value == null;
        }
    }

    /** Whether an exported signal was received or timed out. */
    public enum SignalStatus {
        RECEIVED,
        TIMED_OUT
    }

    /**
     * Exported state of one signal on a task.
     *
     * @param status whether the signal was received or timed out
     * @param value  encoded signal value, or {@code null} for a timed-out or key-only signal
     */
    public record ExportedSignal(SignalStatus status, @Nullable EncodedValue value) {
        public ExportedSignal {
            Objects.requireNonNull(status, "status");
            if (status == SignalStatus.TIMED_OUT && value != null) {
                throw new IllegalArgumentException("A TIMED_OUT signal cannot carry a value");
            }
        }

        public static ExportedSignal received(@Nullable EncodedValue value) {
            return new ExportedSignal(SignalStatus.RECEIVED, value);
        }

        public static ExportedSignal timedOut() {
            return new ExportedSignal(SignalStatus.TIMED_OUT, null);
        }
    }

    /** What {@link ExportOptions} redacted or omitted when producing this bundle. */
    public record Redactions(
        boolean payloadOmitted,
        boolean payloadReplaced,
        List<String> redactedHeaders,
        boolean onceOmitted,
        boolean signalsOmitted,
        boolean tracesOmitted
    ) {
        public static final Redactions NONE = new Redactions(false, false, List.of(), false, false, false);

        public Redactions {
            redactedHeaders = List.copyOf(Objects.requireNonNull(redactedHeaders, "redactedHeaders"));
        }

        public boolean any() {
            return payloadOmitted || payloadReplaced || !redactedHeaders.isEmpty()
                || onceOmitted || signalsOmitted || tracesOmitted;
        }
    }

    private final int schemaVersion;
    private final Instant exportedAt;
    private final long taskId;
    private final String topic;
    private final String identifier;
    private final String state;
    private final String idempotencyKey;
    private final Instant createdAt;
    private final @Nullable Instant completedAt;
    private final @Nullable Instant scheduledFor;
    private final @Nullable Long parentId;
    private final @Nullable Long rootId;
    private final @Nullable Long revivedFrom;
    private final @Nullable Long batchId;
    private final @Nullable BatchSummary batchSummary;
    private final int claims;
    private final int failures;
    private final @Nullable Integer priority;
    private final String contentType;
    private final @Nullable EncodedValue payload;
    private final Map<String, String> headers;
    private final @Nullable String cursor;
    private final Map<String, OnceResult> once;
    private final Map<String, ExportedSignal> signals;
    private final @Nullable String lastError;
    private final @Nullable String errorSignature;
    private final List<VardeAdmin.AttemptError> attempts;
    private final Redactions redactions;

    private TaskExport(Builder b) {
        if (b.schemaVersion != SCHEMA_VERSION) {
            throw new IllegalArgumentException(
                "Unsupported TaskExport schemaVersion: " + b.schemaVersion + " (expected " + SCHEMA_VERSION + ")");
        }
        this.schemaVersion = b.schemaVersion;
        this.exportedAt = Objects.requireNonNull(b.exportedAt, "exportedAt");
        this.taskId = b.taskId;
        this.topic = Checks.notBlank(b.topic, "topic");
        this.identifier = Checks.notBlank(b.identifier, "identifier");
        this.state = Checks.notBlank(b.state, "state");
        this.createdAt = Objects.requireNonNull(b.createdAt, "createdAt");
        this.idempotencyKey = b.idempotencyKey != null
            ? Checks.notBlank(b.idempotencyKey, "idempotencyKey")
            : defaultIdempotencyKey(this.topic, this.taskId, this.createdAt);
        this.completedAt = b.completedAt;
        this.scheduledFor = b.scheduledFor;
        this.parentId = b.parentId;
        this.rootId = b.rootId;
        this.revivedFrom = b.revivedFrom;
        this.batchId = b.batchId;
        this.batchSummary = b.batchSummary;
        if (b.claims < 0) {
            throw new IllegalArgumentException("claims must be >= 0");
        }
        if (b.failures < 0) {
            throw new IllegalArgumentException("failures must be >= 0");
        }
        this.claims = b.claims;
        this.failures = b.failures;
        this.priority = b.priority;
        this.contentType = Checks.notBlank(b.contentType, "contentType");
        this.payload = b.payload;
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(b.headers));
        this.cursor = b.cursor;
        this.once = Collections.unmodifiableMap(new LinkedHashMap<>(b.once));
        this.signals = Collections.unmodifiableMap(new LinkedHashMap<>(b.signals));
        this.lastError = b.lastError;
        this.errorSignature = b.errorSignature;
        this.attempts = List.copyOf(b.attempts);
        this.redactions = Objects.requireNonNull(b.redactions, "redactions");
    }

    public static String defaultIdempotencyKey(String topic, long taskId, Instant createdAt) {
        return topic + ":" + taskId + ":" + ChronoUnit.MICROS.between(Instant.EPOCH, createdAt);
    }

    public static Builder builder(long taskId, String topic, String identifier, String state, Instant createdAt) {
        return new Builder(taskId, topic, identifier, state, createdAt);
    }

    public Builder toBuilder() {
        return new Builder(taskId, topic, identifier, state, createdAt)
            .schemaVersion(schemaVersion)
            .exportedAt(exportedAt)
            .idempotencyKey(idempotencyKey)
            .completedAt(completedAt)
            .scheduledFor(scheduledFor)
            .parentId(parentId)
            .rootId(rootId)
            .revivedFrom(revivedFrom)
            .batchId(batchId)
            .batchSummary(batchSummary)
            .claims(claims)
            .failures(failures)
            .priority(priority)
            .contentType(contentType)
            .payload(payload)
            .headers(headers)
            .cursor(cursor)
            .once(once)
            .signals(signals)
            .lastError(lastError)
            .errorSignature(errorSignature)
            .attempts(attempts)
            .redactions(redactions);
    }

    /** Returns a copy with a different identifier (handy when seeding multiple runs in {@code CrashTest}). */
    public TaskExport withIdentifier(String identifier) {
        return toBuilder().identifier(identifier).build();
    }

    /** Returns a copy with {@code options} applied to redact sensitive fields. */
    public TaskExport redact(ExportOptions options) {
        Objects.requireNonNull(options, "options");
        Builder b = toBuilder();
        boolean payloadOmitted = redactions.payloadOmitted();
        boolean payloadReplaced = redactions.payloadReplaced();
        boolean onceOmitted = redactions.onceOmitted();
        boolean signalsOmitted = redactions.signalsOmitted();
        boolean tracesOmitted = redactions.tracesOmitted();
        List<String> redactedHeaderNames = new ArrayList<>(redactions.redactedHeaders());

        if (options.omitPayload()) {
            b.payload(null);
            payloadOmitted = true;
            payloadReplaced = false;
        } else if (options.replacementContentType() != null && options.replacementPayload() != null) {
            String ct = options.replacementContentType();
            byte[] replacement = options.replacementPayload();
            b.contentType(ct).payload(EncodedValue.of(ct, replacement));
            payloadReplaced = true;
            payloadOmitted = false;
        }

        if (options.redactAllHeaders() || !options.redactedHeaders().isEmpty()) {
            Map<String, String> nextHeaders = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if (options.shouldRedactHeader(entry.getKey())) {
                    nextHeaders.put(entry.getKey(), options.redactionPlaceholder());
                    if (!redactedHeaderNames.contains(entry.getKey())) {
                        redactedHeaderNames.add(entry.getKey());
                    }
                } else {
                    nextHeaders.put(entry.getKey(), entry.getValue());
                }
            }
            b.headers(nextHeaders);
        }

        if (options.omitOnceResults()) {
            b.once(Map.of());
            onceOmitted = true;
        }
        if (options.omitSignals()) {
            b.signals(Map.of());
            signalsOmitted = true;
        }
        if (options.omitErrorTraces()) {
            List<VardeAdmin.AttemptError> stripped = attempts.stream()
                .map(a -> a.trace() == null ? a : a.toBuilder().trace(null).build())
                .toList();
            b.attempts(stripped);
            tracesOmitted = true;
        }

        b.redactions(new Redactions(payloadOmitted, payloadReplaced, redactedHeaderNames,
            onceOmitted, signalsOmitted, tracesOmitted));
        return b.build();
    }

    /** Serializes this bundle to formatted JSON without requiring any external JSON library. */
    public String toJson() {
        return TaskExportJson.write(this);
    }

    /** Parses a bundle from JSON produced by {@link #toJson()} or {@code GET /api/tasks/{id}/export}. */
    public static TaskExport fromJson(String json) {
        return TaskExportJson.read(Objects.requireNonNull(json, "json"));
    }

    /** Reads and parses a bundle from a UTF-8 JSON file on disk. */
    public static TaskExport fromFile(Path file) throws IOException {
        Objects.requireNonNull(file, "file");
        return fromJson(Files.readString(file, StandardCharsets.UTF_8));
    }

    /** Writes this bundle as formatted UTF-8 JSON to {@code file}. */
    public void writeTo(Path file) throws IOException {
        Objects.requireNonNull(file, "file");
        Files.writeString(file, toJson(), StandardCharsets.UTF_8);
    }

    public int schemaVersion() {
        return schemaVersion;
    }

    public Instant exportedAt() {
        return exportedAt;
    }

    public long taskId() {
        return taskId;
    }

    public String topic() {
        return topic;
    }

    public String identifier() {
        return identifier;
    }

    public String state() {
        return state;
    }

    public String idempotencyKey() {
        return idempotencyKey;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public @Nullable Instant completedAt() {
        return completedAt;
    }

    public @Nullable Instant scheduledFor() {
        return scheduledFor;
    }

    public @Nullable Long parentId() {
        return parentId;
    }

    public @Nullable Long rootId() {
        return rootId;
    }

    public @Nullable Long revivedFrom() {
        return revivedFrom;
    }

    public @Nullable Long batchId() {
        return batchId;
    }

    public @Nullable BatchSummary batchSummary() {
        return batchSummary;
    }

    public int claims() {
        return claims;
    }

    public int failures() {
        return failures;
    }

    public @Nullable Integer priority() {
        return priority;
    }

    public String contentType() {
        return contentType;
    }

    public @Nullable EncodedValue payload() {
        return payload;
    }

    /** Decoded raw payload bytes, or {@code null} if this task has no payload or it was omitted. */
    public byte @Nullable [] payloadBytes() {
        return payload != null ? payload.decodeBytes() : null;
    }

    public Map<String, String> headers() {
        return headers;
    }

    public @Nullable String cursor() {
        return cursor;
    }

    public Map<String, OnceResult> once() {
        return once;
    }

    public Map<String, ExportedSignal> signals() {
        return signals;
    }

    public @Nullable String lastError() {
        return lastError;
    }

    public @Nullable String errorSignature() {
        return errorSignature;
    }

    public List<VardeAdmin.AttemptError> attempts() {
        return attempts;
    }

    public Redactions redactions() {
        return redactions;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof TaskExport other
            && schemaVersion == other.schemaVersion
            && exportedAt.equals(other.exportedAt)
            && taskId == other.taskId
            && topic.equals(other.topic)
            && identifier.equals(other.identifier)
            && state.equals(other.state)
            && idempotencyKey.equals(other.idempotencyKey)
            && createdAt.equals(other.createdAt)
            && Objects.equals(completedAt, other.completedAt)
            && Objects.equals(scheduledFor, other.scheduledFor)
            && Objects.equals(parentId, other.parentId)
            && Objects.equals(rootId, other.rootId)
            && Objects.equals(revivedFrom, other.revivedFrom)
            && Objects.equals(batchId, other.batchId)
            && Objects.equals(batchSummary, other.batchSummary)
            && claims == other.claims
            && failures == other.failures
            && Objects.equals(priority, other.priority)
            && contentType.equals(other.contentType)
            && Objects.equals(payload, other.payload)
            && headers.equals(other.headers)
            && Objects.equals(cursor, other.cursor)
            && once.equals(other.once)
            && signals.equals(other.signals)
            && Objects.equals(lastError, other.lastError)
            && Objects.equals(errorSignature, other.errorSignature)
            && attempts.equals(other.attempts)
            && redactions.equals(other.redactions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schemaVersion, exportedAt, taskId, topic, identifier, state, idempotencyKey, createdAt,
            completedAt, scheduledFor, parentId, rootId, revivedFrom, batchId, batchSummary, claims, failures,
            priority, contentType, payload, headers, cursor, once, signals, lastError, errorSignature, attempts,
            redactions);
    }

    @Override
    public String toString() {
        return "TaskExport[taskId=" + taskId + ", topic=" + topic + ", identifier=" + identifier + ", state=" + state + ']';
    }

    /** Builder for {@link TaskExport}. */
    public static final class Builder {
        private int schemaVersion = SCHEMA_VERSION;
        private Instant exportedAt;
        private final long taskId;
        private final String topic;
        private String identifier;
        private final String state;
        private @Nullable String idempotencyKey;
        private final Instant createdAt;
        private @Nullable Instant completedAt;
        private @Nullable Instant scheduledFor;
        private @Nullable Long parentId;
        private @Nullable Long rootId;
        private @Nullable Long revivedFrom;
        private @Nullable Long batchId;
        private @Nullable BatchSummary batchSummary;
        private int claims;
        private int failures;
        private @Nullable Integer priority;
        private String contentType = "bin";
        private @Nullable EncodedValue payload;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private @Nullable String cursor;
        private final Map<String, OnceResult> once = new LinkedHashMap<>();
        private final Map<String, ExportedSignal> signals = new LinkedHashMap<>();
        private @Nullable String lastError;
        private @Nullable String errorSignature;
        private final List<VardeAdmin.AttemptError> attempts = new ArrayList<>();
        private Redactions redactions = Redactions.NONE;

        private Builder(long taskId, String topic, String identifier, String state, Instant createdAt) {
            this.taskId = taskId;
            this.topic = Checks.notBlank(topic, "topic");
            this.identifier = Checks.notBlank(identifier, "identifier");
            this.state = Checks.notBlank(state, "state");
            this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
            this.exportedAt = createdAt;
        }

        public Builder schemaVersion(int schemaVersion) {
            this.schemaVersion = schemaVersion;
            return this;
        }

        public Builder exportedAt(Instant exportedAt) {
            this.exportedAt = Objects.requireNonNull(exportedAt, "exportedAt");
            return this;
        }

        public Builder identifier(String identifier) {
            this.identifier = Checks.notBlank(identifier, "identifier");
            return this;
        }

        public Builder idempotencyKey(@Nullable String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public Builder completedAt(@Nullable Instant completedAt) {
            this.completedAt = completedAt;
            return this;
        }

        public Builder scheduledFor(@Nullable Instant scheduledFor) {
            this.scheduledFor = scheduledFor;
            return this;
        }

        public Builder parentId(@Nullable Long parentId) {
            this.parentId = parentId;
            return this;
        }

        public Builder rootId(@Nullable Long rootId) {
            this.rootId = rootId;
            return this;
        }

        public Builder revivedFrom(@Nullable Long revivedFrom) {
            this.revivedFrom = revivedFrom;
            return this;
        }

        public Builder batchId(@Nullable Long batchId) {
            this.batchId = batchId;
            return this;
        }

        public Builder batchSummary(@Nullable BatchSummary batchSummary) {
            this.batchSummary = batchSummary;
            return this;
        }

        public Builder claims(int claims) {
            this.claims = claims;
            return this;
        }

        public Builder failures(int failures) {
            this.failures = failures;
            return this;
        }

        public Builder priority(@Nullable Integer priority) {
            this.priority = priority;
            return this;
        }

        public Builder contentType(String contentType) {
            this.contentType = Checks.notBlank(contentType, "contentType");
            return this;
        }

        public Builder payload(@Nullable EncodedValue payload) {
            this.payload = payload;
            return this;
        }

        public Builder headers(Map<String, String> headers) {
            this.headers.clear();
            this.headers.putAll(Objects.requireNonNull(headers, "headers"));
            return this;
        }

        public Builder cursor(@Nullable String cursor) {
            this.cursor = cursor;
            return this;
        }

        public Builder once(Map<String, OnceResult> once) {
            this.once.clear();
            this.once.putAll(Objects.requireNonNull(once, "once"));
            return this;
        }

        public Builder signals(Map<String, ExportedSignal> signals) {
            this.signals.clear();
            this.signals.putAll(Objects.requireNonNull(signals, "signals"));
            return this;
        }

        public Builder lastError(@Nullable String lastError) {
            this.lastError = lastError;
            return this;
        }

        public Builder errorSignature(@Nullable String errorSignature) {
            this.errorSignature = errorSignature;
            return this;
        }

        public Builder attempts(List<VardeAdmin.AttemptError> attempts) {
            this.attempts.clear();
            this.attempts.addAll(Objects.requireNonNull(attempts, "attempts"));
            return this;
        }

        public Builder redactions(Redactions redactions) {
            this.redactions = Objects.requireNonNull(redactions, "redactions");
            return this;
        }

        public TaskExport build() {
            return new TaskExport(this);
        }
    }
}
