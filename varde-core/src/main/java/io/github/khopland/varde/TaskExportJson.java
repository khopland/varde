package io.github.khopland.varde;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Zero-dependency JSON encoder and parser for {@link TaskExport}, so repro bundles work in {@code varde-core}
 * and {@code varde-junit} without requiring Jackson on the classpath.
 */
final class TaskExportJson {

    private TaskExportJson() {}

    static String write(TaskExport export) {
        Writer w = new Writer();
        w.beginObject();
        w.field("schemaVersion", export.schemaVersion());
        w.field("exportedAt", export.exportedAt().toString());
        w.field("taskId", export.taskId());
        w.field("topic", export.topic());
        w.field("identifier", export.identifier());
        w.field("state", export.state());
        w.field("idempotencyKey", export.idempotencyKey());
        w.field("createdAt", export.createdAt().toString());
        w.nullableStringField("completedAt", export.completedAt() != null ? export.completedAt().toString() : null);
        w.nullableStringField("scheduledFor", export.scheduledFor() != null ? export.scheduledFor().toString() : null);
        w.nullableLongField("parentId", export.parentId());
        w.nullableLongField("rootId", export.rootId());
        w.nullableLongField("revivedFrom", export.revivedFrom());
        w.nullableLongField("batchId", export.batchId());
        w.key("batchSummary");
        if (export.batchSummary() == null) {
            w.raw("null");
        } else {
            writeBatchSummary(w, export.batchSummary());
        }
        w.field("claims", export.claims());
        w.field("failures", export.failures());
        w.nullableLongField("priority", export.priority() != null ? export.priority().longValue() : null);
        w.field("contentType", export.contentType());
        w.key("payload");
        if (export.payload() == null) {
            w.raw("null");
        } else {
            writeEncodedValue(w, export.payload(), false);
        }
        w.key("headers");
        writeStringMap(w, export.headers());
        w.nullableStringField("cursor", export.cursor());
        w.key("once");
        writeOnceMap(w, export.once());
        w.key("signals");
        writeSignalsMap(w, export.signals());
        w.nullableStringField("lastError", export.lastError());
        w.nullableStringField("errorSignature", export.errorSignature());
        w.key("attempts");
        writeAttempts(w, export.attempts());
        w.key("redactions");
        writeRedactions(w, export.redactions());
        w.endObject();
        w.newline();
        return w.toString();
    }

    private static void writeBatchSummary(Writer w, BatchSummary summary) {
        w.beginObject();
        w.field("batchId", summary.batchId());
        w.field("name", summary.name());
        w.field("total", summary.total());
        w.field("succeeded", summary.succeeded());
        w.field("deadLettered", summary.deadLettered());
        w.field("cancelled", summary.cancelled());
        w.field("filtered", summary.filtered());
        w.field("expired", summary.expired());
        w.endObject();
    }

    private static void writeEncodedValue(Writer w, TaskExport.EncodedValue value, boolean includeContentType) {
        w.beginObject();
        if (includeContentType) {
            w.field("contentType", value.contentType());
        }
        w.field("encoding", value.encoding().wire());
        w.field("data", value.data());
        w.endObject();
    }

    private static void writeStringMap(Writer w, Map<String, String> map) {
        if (map.isEmpty()) {
            w.raw("{}");
            return;
        }
        w.beginObject();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            w.field(entry.getKey(), entry.getValue());
        }
        w.endObject();
    }

    private static void writeOnceMap(Writer w, Map<String, TaskExport.OnceResult> once) {
        if (once.isEmpty()) {
            w.raw("{}");
            return;
        }
        w.beginObject();
        for (Map.Entry<String, TaskExport.OnceResult> entry : once.entrySet()) {
            w.key(entry.getKey());
            TaskExport.EncodedValue value = entry.getValue().value();
            if (value == null) {
                w.raw("null");
            } else {
                writeEncodedValue(w, value, true);
            }
        }
        w.endObject();
    }

    private static void writeSignalsMap(Writer w, Map<String, TaskExport.ExportedSignal> signals) {
        if (signals.isEmpty()) {
            w.raw("{}");
            return;
        }
        w.beginObject();
        for (Map.Entry<String, TaskExport.ExportedSignal> entry : signals.entrySet()) {
            w.key(entry.getKey());
            TaskExport.ExportedSignal sig = entry.getValue();
            w.beginObject();
            w.field("status", sig.status().name());
            w.key("value");
            if (sig.value() == null) {
                w.raw("null");
            } else {
                writeEncodedValue(w, sig.value(), true);
            }
            w.endObject();
        }
        w.endObject();
    }

    private static void writeAttempts(Writer w, List<VardeAdmin.AttemptError> attempts) {
        if (attempts.isEmpty()) {
            w.raw("[]");
            return;
        }
        w.beginArray();
        for (VardeAdmin.AttemptError attempt : attempts) {
            w.nextElement();
            w.beginObject();
            w.field("attempt", attempt.attempt());
            w.field("failedAt", attempt.failedAt().toString());
            w.nullableStringField("node", attempt.node());
            w.field("kind", attempt.kind().name());
            w.nullableStringField("error", attempt.error());
            w.nullableStringField("trace", attempt.trace());
            w.endObject();
        }
        w.endArray();
    }

    private static void writeRedactions(Writer w, TaskExport.Redactions redactions) {
        w.beginObject();
        w.field("payloadOmitted", redactions.payloadOmitted());
        w.field("payloadReplaced", redactions.payloadReplaced());
        w.key("redactedHeaders");
        if (redactions.redactedHeaders().isEmpty()) {
            w.raw("[]");
        } else {
            w.beginArray();
            for (String header : redactions.redactedHeaders()) {
                w.nextElement();
                w.string(header);
            }
            w.endArray();
        }
        w.field("onceOmitted", redactions.onceOmitted());
        w.field("signalsOmitted", redactions.signalsOmitted());
        w.field("tracesOmitted", redactions.tracesOmitted());
        w.endObject();
    }

    // ---- parsing ----

    static TaskExport read(String json) {
        Parser parser = new Parser(json);
        Object parsed = parser.parseValue();
        parser.expectEnd();
        Map<String, @Nullable Object> root = asObject(parsed, "root");

        int schemaVersion = requireInt(root, "schemaVersion");
        if (schemaVersion != TaskExport.SCHEMA_VERSION) {
            throw new IllegalArgumentException(
                "Unsupported TaskExport schemaVersion: " + schemaVersion + " (expected " + TaskExport.SCHEMA_VERSION + ")");
        }
        long taskId = requireLong(root, "taskId");
        String topic = requireString(root, "topic");
        String identifier = requireString(root, "identifier");
        String state = requireString(root, "state");
        Instant createdAt = Instant.parse(requireString(root, "createdAt"));
        String contentType = requireString(root, "contentType");

        TaskExport.Builder builder = TaskExport.builder(taskId, topic, identifier, state, createdAt)
            .schemaVersion(schemaVersion)
            .contentType(contentType);

        String exportedAt = optionalString(root, "exportedAt");
        if (exportedAt != null) {
            builder.exportedAt(Instant.parse(exportedAt));
        }
        builder.idempotencyKey(optionalString(root, "idempotencyKey"));
        builder.completedAt(optionalInstant(root, "completedAt"));
        builder.scheduledFor(optionalInstant(root, "scheduledFor"));
        builder.parentId(optionalLong(root, "parentId"));
        builder.rootId(optionalLong(root, "rootId"));
        builder.revivedFrom(optionalLong(root, "revivedFrom"));
        builder.batchId(optionalLong(root, "batchId"));
        builder.batchSummary(parseBatchSummary(root.get("batchSummary")));
        builder.claims(optionalInt(root, "claims", 0));
        builder.failures(optionalInt(root, "failures", 0));
        Long priority = optionalLong(root, "priority");
        if (priority != null) {
            builder.priority(Math.toIntExact(priority));
        }

        Object payloadNode = root.get("payload");
        if (payloadNode != null) {
            builder.payload(parseEncodedValue(payloadNode, contentType, "payload"));
        }

        builder.headers(parseStringMap(root.get("headers"), "headers"));
        builder.cursor(optionalString(root, "cursor"));
        builder.once(parseOnceMap(root.get("once")));
        builder.signals(parseSignalsMap(root.get("signals")));
        builder.lastError(optionalString(root, "lastError"));
        builder.errorSignature(optionalString(root, "errorSignature"));
        builder.attempts(parseAttempts(root.get("attempts")));
        builder.redactions(parseRedactions(root.get("redactions")));

        return builder.build();
    }

    private static @Nullable BatchSummary parseBatchSummary(@Nullable Object node) {
        if (node == null) {
            return null;
        }
        Map<String, @Nullable Object> obj = asObject(node, "batchSummary");
        return new BatchSummary(
            requireLong(obj, "batchId"),
            requireString(obj, "name"),
            requireInt(obj, "total"),
            requireInt(obj, "succeeded"),
            requireInt(obj, "deadLettered"),
            requireInt(obj, "cancelled"),
            requireInt(obj, "filtered"),
            requireInt(obj, "expired")
        );
    }

    private static TaskExport.EncodedValue parseEncodedValue(
        Object node, @Nullable String fallbackContentType, String field
    ) {
        Map<String, @Nullable Object> obj = asObject(node, field);
        String contentType = optionalString(obj, "contentType");
        if (contentType == null) {
            if (fallbackContentType == null) {
                throw new IllegalArgumentException("Missing '" + field + ".contentType'");
            }
            contentType = fallbackContentType;
        }
        TaskExport.Encoding encoding = TaskExport.Encoding.fromWire(requireString(obj, "encoding"));
        String data = requireString(obj, "data");
        return new TaskExport.EncodedValue(contentType, encoding, data);
    }

    private static Map<String, String> parseStringMap(@Nullable Object node, String field) {
        if (node == null) {
            return Map.of();
        }
        Map<String, @Nullable Object> obj = asObject(node, field);
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, @Nullable Object> entry : obj.entrySet()) {
            Object v = entry.getValue();
            if (!(v instanceof String s)) {
                throw new IllegalArgumentException("Expected string value for '" + field + "." + entry.getKey() + "'");
            }
            out.put(entry.getKey(), s);
        }
        return out;
    }

    private static Map<String, TaskExport.OnceResult> parseOnceMap(@Nullable Object node) {
        if (node == null) {
            return Map.of();
        }
        Map<String, @Nullable Object> obj = asObject(node, "once");
        Map<String, TaskExport.OnceResult> out = new LinkedHashMap<>();
        for (Map.Entry<String, @Nullable Object> entry : obj.entrySet()) {
            Object v = entry.getValue();
            if (v == null) {
                out.put(entry.getKey(), TaskExport.OnceResult.NULL_RESULT);
            } else {
                out.put(entry.getKey(), TaskExport.OnceResult.of(parseEncodedValue(v, null, "once." + entry.getKey())));
            }
        }
        return out;
    }

    private static Map<String, TaskExport.ExportedSignal> parseSignalsMap(@Nullable Object node) {
        if (node == null) {
            return Map.of();
        }
        Map<String, @Nullable Object> obj = asObject(node, "signals");
        Map<String, TaskExport.ExportedSignal> out = new LinkedHashMap<>();
        for (Map.Entry<String, @Nullable Object> entry : obj.entrySet()) {
            Map<String, @Nullable Object> sigObj = asObject(entry.getValue(), "signals." + entry.getKey());
            TaskExport.SignalStatus status = TaskExport.SignalStatus.valueOf(requireString(sigObj, "status"));
            Object valueNode = sigObj.get("value");
            TaskExport.EncodedValue value = valueNode == null
                ? null
                : parseEncodedValue(valueNode, null, "signals." + entry.getKey() + ".value");
            out.put(entry.getKey(), new TaskExport.ExportedSignal(status, value));
        }
        return out;
    }

    private static List<VardeAdmin.AttemptError> parseAttempts(@Nullable Object node) {
        if (node == null) {
            return List.of();
        }
        List<@Nullable Object> list = asArray(node, "attempts");
        List<VardeAdmin.AttemptError> out = new ArrayList<>(list.size());
        for (int i = 0; i < list.size(); i++) {
            Map<String, @Nullable Object> obj = asObject(list.get(i), "attempts[" + i + "]");
            out.add(VardeAdmin.AttemptError.builder(
                    requireInt(obj, "attempt"),
                    Instant.parse(requireString(obj, "failedAt")),
                    VardeAdmin.AttemptKind.valueOf(requireString(obj, "kind")))
                .node(optionalString(obj, "node"))
                .error(optionalString(obj, "error"))
                .trace(optionalString(obj, "trace"))
                .build());
        }
        return out;
    }

    private static TaskExport.Redactions parseRedactions(@Nullable Object node) {
        if (node == null) {
            return TaskExport.Redactions.NONE;
        }
        Map<String, @Nullable Object> obj = asObject(node, "redactions");
        List<String> redactedHeaders = new ArrayList<>();
        Object headersNode = obj.get("redactedHeaders");
        if (headersNode != null) {
            for (Object item : asArray(headersNode, "redactions.redactedHeaders")) {
                if (!(item instanceof String s)) {
                    throw new IllegalArgumentException("Expected string in 'redactions.redactedHeaders'");
                }
                redactedHeaders.add(s);
            }
        }
        return new TaskExport.Redactions(
            optionalBoolean(obj, "payloadOmitted"),
            optionalBoolean(obj, "payloadReplaced"),
            redactedHeaders,
            optionalBoolean(obj, "onceOmitted"),
            optionalBoolean(obj, "signalsOmitted"),
            optionalBoolean(obj, "tracesOmitted")
        );
    }

    @SuppressWarnings("unchecked")
    private static Map<String, @Nullable Object> asObject(@Nullable Object node, String field) {
        if (!(node instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("Expected JSON object for '" + field + "'");
        }
        return (Map<String, @Nullable Object>) map;
    }

    @SuppressWarnings("unchecked")
    private static List<@Nullable Object> asArray(@Nullable Object node, String field) {
        if (!(node instanceof List<?> list)) {
            throw new IllegalArgumentException("Expected JSON array for '" + field + "'");
        }
        return (List<@Nullable Object>) list;
    }

    private static String requireString(Map<String, @Nullable Object> obj, String key) {
        Object v = obj.get(key);
        if (!(v instanceof String s)) {
            throw new IllegalArgumentException("Missing or non-string field '" + key + "'");
        }
        return s;
    }

    private static @Nullable String optionalString(Map<String, @Nullable Object> obj, String key) {
        Object v = obj.get(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof String s)) {
            throw new IllegalArgumentException("Expected string for field '" + key + "'");
        }
        return s;
    }

    private static @Nullable Instant optionalInstant(Map<String, @Nullable Object> obj, String key) {
        String s = optionalString(obj, key);
        return s != null ? Instant.parse(s) : null;
    }

    private static long requireLong(Map<String, @Nullable Object> obj, String key) {
        Long v = optionalLong(obj, key);
        if (v == null) {
            throw new IllegalArgumentException("Missing integer field '" + key + "'");
        }
        return v;
    }

    private static @Nullable Long optionalLong(Map<String, @Nullable Object> obj, String key) {
        Object v = obj.get(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof Long l)) {
            throw new IllegalArgumentException("Expected integer for field '" + key + "'");
        }
        return l;
    }

    private static int requireInt(Map<String, @Nullable Object> obj, String key) {
        return Math.toIntExact(requireLong(obj, key));
    }

    private static int optionalInt(Map<String, @Nullable Object> obj, String key, int defaultValue) {
        Long v = optionalLong(obj, key);
        return v != null ? Math.toIntExact(v) : defaultValue;
    }

    private static boolean optionalBoolean(Map<String, @Nullable Object> obj, String key) {
        Object v = obj.get(key);
        if (v == null) {
            return false;
        }
        if (!(v instanceof Boolean b)) {
            throw new IllegalArgumentException("Expected boolean for field '" + key + "'");
        }
        return b;
    }

    // ---- pretty JSON writer ----

    private static final class Writer {
        private final StringBuilder sb = new StringBuilder(512);
        private final List<Boolean> needsComma = new ArrayList<>();
        private int indent;

        void beginObject() {
            sb.append('{');
            indent += 2;
            needsComma.add(false);
        }

        void endObject() {
            boolean hadEntries = needsComma.removeLast();
            indent -= 2;
            if (hadEntries) {
                newlineAndIndent();
            }
            sb.append('}');
        }

        void beginArray() {
            sb.append('[');
            indent += 2;
            needsComma.add(false);
        }

        void endArray() {
            boolean hadEntries = needsComma.removeLast();
            indent -= 2;
            if (hadEntries) {
                newlineAndIndent();
            }
            sb.append(']');
        }

        void nextElement() {
            if (needsComma.getLast()) {
                sb.append(',');
            } else {
                needsComma.set(needsComma.size() - 1, true);
            }
            newlineAndIndent();
        }

        void key(String name) {
            nextElement();
            string(name);
            sb.append(": ");
        }

        void field(String name, String value) {
            key(name);
            string(value);
        }

        void field(String name, long value) {
            key(name);
            sb.append(value);
        }

        void field(String name, boolean value) {
            key(name);
            sb.append(value);
        }

        void nullableStringField(String name, @Nullable String value) {
            key(name);
            if (value == null) {
                sb.append("null");
            } else {
                string(value);
            }
        }

        void nullableLongField(String name, @Nullable Long value) {
            key(name);
            if (value == null) {
                sb.append("null");
            } else {
                sb.append(value);
            }
        }

        void raw(String literal) {
            sb.append(literal);
        }

        void string(String s) {
            sb.append('"');
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"' -> sb.append("\\\"");
                    case '\\' -> sb.append("\\\\");
                    case '\b' -> sb.append("\\b");
                    case '\f' -> sb.append("\\f");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            sb.append(String.format("\\u%04x", (int) c));
                        } else {
                            sb.append(c);
                        }
                    }
                }
            }
            sb.append('"');
        }

        void newline() {
            sb.append('\n');
        }

        private void newlineAndIndent() {
            sb.append('\n');
            for (int i = 0; i < indent; i++) {
                sb.append(' ');
            }
        }

        @Override
        public String toString() {
            return sb.toString();
        }
    }

    // ---- recursive-descent JSON parser ----

    private static final class Parser {
        private final String input;
        private int pos;

        Parser(String input) {
            this.input = input;
        }

        @Nullable Object parseValue() {
            skipWhitespace();
            if (pos >= input.length()) {
                throw error("Unexpected end of JSON input");
            }
            return switch (input.charAt(pos)) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't' -> parseLiteral("true", true);
                case 'f' -> parseLiteral("false", false);
                case 'n' -> parseLiteral("null", null);
                default -> parseNumber();
            };
        }

        void expectEnd() {
            skipWhitespace();
            if (pos != input.length()) {
                throw error("Unexpected trailing content");
            }
        }

        private Map<String, @Nullable Object> parseObject() {
            pos++; // '{'
            Map<String, @Nullable Object> map = new LinkedHashMap<>();
            skipWhitespace();
            if (peek('}')) {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                if (!peek('"')) {
                    throw error("Expected object key string");
                }
                String key = parseString();
                skipWhitespace();
                expect(':');
                Object value = parseValue();
                map.put(key, value);
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else if (peek('}')) {
                    pos++;
                    return map;
                } else {
                    throw error("Expected ',' or '}' in object");
                }
            }
        }

        private List<@Nullable Object> parseArray() {
            pos++; // '['
            List<@Nullable Object> list = new ArrayList<>();
            skipWhitespace();
            if (peek(']')) {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else if (peek(']')) {
                    pos++;
                    return list;
                } else {
                    throw error("Expected ',' or ']' in array");
                }
            }
        }

        private String parseString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < input.length()) {
                char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= input.length()) {
                        throw error("Unterminated escape sequence");
                    }
                    char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > input.length()) {
                                throw error("Incomplete unicode escape");
                            }
                            String hex = input.substring(pos, pos + 4);
                            pos += 4;
                            try {
                                sb.append((char) Integer.parseInt(hex, 16));
                            } catch (NumberFormatException e) {
                                throw error("Invalid unicode escape \\u" + hex);
                            }
                        }
                        default -> throw error("Invalid escape character '\\" + esc + "'");
                    }
                } else if (c < 0x20) {
                    throw error("Unescaped control character in string");
                } else {
                    sb.append(c);
                }
            }
            throw error("Unterminated JSON string");
        }

        private @Nullable Object parseLiteral(String literal, @Nullable Object value) {
            if (!input.startsWith(literal, pos)) {
                throw error("Expected '" + literal + "'");
            }
            pos += literal.length();
            return value;
        }

        private Number parseNumber() {
            int start = pos;
            if (peek('-')) {
                pos++;
            }
            int digitsStart = pos;
            while (pos < input.length() && isDigit(input.charAt(pos))) {
                pos++;
            }
            if (pos == digitsStart) {
                throw error("Expected number");
            }
            boolean decimal = false;
            if (peek('.')) {
                decimal = true;
                pos++;
                int fracStart = pos;
                while (pos < input.length() && isDigit(input.charAt(pos))) {
                    pos++;
                }
                if (pos == fracStart) {
                    throw error("Expected digits after '.'");
                }
            }
            if (peek('e') || peek('E')) {
                decimal = true;
                pos++;
                if (peek('+') || peek('-')) {
                    pos++;
                }
                int expStart = pos;
                while (pos < input.length() && isDigit(input.charAt(pos))) {
                    pos++;
                }
                if (pos == expStart) {
                    throw error("Expected exponent digits");
                }
            }
            String token = input.substring(start, pos);
            try {
                if (decimal) {
                    return Double.valueOf(token);
                }
                return Long.valueOf(token);
            } catch (NumberFormatException e) {
                throw error("Invalid number: " + token);
            }
        }

        private void skipWhitespace() {
            while (pos < input.length()) {
                char c = input.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        private boolean peek(char expected) {
            return pos < input.length() && input.charAt(pos) == expected;
        }

        private void expect(char expected) {
            if (!peek(expected)) {
                throw error("Expected '" + expected + "'");
            }
            pos++;
        }

        private static boolean isDigit(char c) {
            return c >= '0' && c <= '9';
        }

        private IllegalArgumentException error(String message) {
            return new IllegalArgumentException("Invalid TaskExport JSON at position " + pos + ": " + message);
        }
    }
}
