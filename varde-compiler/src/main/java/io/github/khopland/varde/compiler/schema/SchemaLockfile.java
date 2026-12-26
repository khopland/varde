package io.github.khopland.varde.compiler.schema;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.jspecify.annotations.Nullable;

/**
 * Zero-dependency canonical JSON reader and writer for {@code varde-schemas.lock.json}.
 */
public final class SchemaLockfile {

    private SchemaLockfile() {}

    public static void write(Path path, SchemaSnapshot snapshot) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Files.writeString(path, toJson(snapshot), StandardCharsets.UTF_8);
    }

    public static SchemaSnapshot read(Path path) throws IOException {
        String content = Files.readString(path, StandardCharsets.UTF_8);
        return fromJson(content);
    }

    public static String toJson(SchemaSnapshot snapshot) {
        StringBuilder sb = new StringBuilder();
        sb.append("{\n");
        sb.append("  \"formatVersion\": ").append(snapshot.formatVersion()).append(",\n");

        sb.append("  \"topics\": ");
        writeTopics(sb, snapshot.topics());
        sb.append(",\n");

        sb.append("  \"workflows\": ");
        writeWorkflows(sb, snapshot.workflows());
        sb.append(",\n");

        sb.append("  \"types\": ");
        writeTypes(sb, snapshot.types());
        sb.append("\n}\n");
        return sb.toString();
    }

    private static void writeTopics(StringBuilder sb, Map<String, SchemaSnapshot.TopicSchema> topics) {
        if (topics.isEmpty()) {
            sb.append("{}");
            return;
        }
        sb.append("{\n");
        int i = 0;
        for (Map.Entry<String, SchemaSnapshot.TopicSchema> entry : new TreeMap<>(topics).entrySet()) {
            if (i++ > 0) {
                sb.append(",\n");
            }
            sb.append("    ").append(quote(entry.getKey())).append(": { \"payload\": ")
                .append(entry.getValue().payload() == null ? "null" : quote(entry.getValue().payload()))
                .append(" }");
        }
        sb.append("\n  }");
    }

    private static void writeWorkflows(StringBuilder sb, Map<String, SchemaSnapshot.WorkflowSchema> workflows) {
        if (workflows.isEmpty()) {
            sb.append("{}");
            return;
        }
        sb.append("{\n");
        int i = 0;
        for (Map.Entry<String, SchemaSnapshot.WorkflowSchema> entry : new TreeMap<>(workflows).entrySet()) {
            if (i++ > 0) {
                sb.append(",\n");
            }
            SchemaSnapshot.WorkflowSchema wf = entry.getValue();
            sb.append("    ").append(quote(entry.getKey())).append(": {\n");
            sb.append("      \"input\": ").append(wf.input() == null ? "null" : quote(wf.input())).append(",\n");
            sb.append("      \"output\": ").append(wf.output() == null ? "null" : quote(wf.output())).append(",\n");
            sb.append("      \"signals\": ");
            writeStringMap(sb, wf.signals());
            sb.append(",\n");
            sb.append("      \"stepResults\": ");
            writeStringList(sb, wf.stepResults());
            sb.append("\n    }");
        }
        sb.append("\n  }");
    }

    private static void writeTypes(StringBuilder sb, Map<String, SchemaSnapshot.TypeSchema> types) {
        if (types.isEmpty()) {
            sb.append("{}");
            return;
        }
        sb.append("{\n");
        int i = 0;
        for (Map.Entry<String, SchemaSnapshot.TypeSchema> entry : new TreeMap<>(types).entrySet()) {
            if (i++ > 0) {
                sb.append(",\n");
            }
            SchemaSnapshot.TypeSchema ts = entry.getValue();
            sb.append("    ").append(quote(entry.getKey())).append(": {\n");
            sb.append("      \"kind\": ").append(quote(ts.kind().name())).append(",\n");
            sb.append("      \"fields\": ");
            writeFields(sb, ts.fields());
            sb.append(",\n");
            sb.append("      \"enumConstants\": ");
            writeStringList(sb, ts.enumConstants());
            sb.append(",\n");
            sb.append("      \"permittedSubtypes\": ");
            writeStringList(sb, ts.permittedSubtypes());
            sb.append("\n    }");
        }
        sb.append("\n  }");
    }

    private static void writeFields(StringBuilder sb, Map<String, SchemaSnapshot.FieldSchema> fields) {
        if (fields.isEmpty()) {
            sb.append("{}");
            return;
        }
        sb.append("{\n");
        int i = 0;
        for (Map.Entry<String, SchemaSnapshot.FieldSchema> entry : new TreeMap<>(fields).entrySet()) {
            if (i++ > 0) {
                sb.append(",\n");
            }
            SchemaSnapshot.FieldSchema fs = entry.getValue();
            sb.append("        ").append(quote(entry.getKey())).append(": { \"type\": ")
                .append(quote(fs.type())).append(", \"nullable\": ").append(fs.nullable())
                .append(", \"aliases\": ");
            writeStringList(sb, fs.aliases());
            sb.append(" }");
        }
        sb.append("\n      }");
    }

    private static void writeStringMap(StringBuilder sb, Map<String, String> map) {
        if (map.isEmpty()) {
            sb.append("{}");
            return;
        }
        sb.append("{ ");
        int i = 0;
        for (Map.Entry<String, String> entry : new TreeMap<>(map).entrySet()) {
            if (i++ > 0) {
                sb.append(", ");
            }
            sb.append(quote(entry.getKey())).append(": ").append(quote(entry.getValue()));
        }
        sb.append(" }");
    }

    private static void writeStringList(StringBuilder sb, List<String> list) {
        if (list.isEmpty()) {
            sb.append("[]");
            return;
        }
        sb.append('[');
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(quote(list.get(i)));
        }
        sb.append(']');
    }

    private static String quote(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> sb.append(c);
            }
        }
        return sb.append('"').toString();
    }

    @SuppressWarnings("unchecked")
    public static SchemaSnapshot fromJson(String json) throws IOException {
        JsonParser parser = new JsonParser(json);
        Object rootObj = parser.parseValue();
        if (!(rootObj instanceof Map<?, ?> rawRoot)) {
            throw new IOException("Expected JSON object at root of schema lockfile");
        }
        Map<String, Object> root = (Map<String, Object>) rawRoot;
        int formatVersion = root.get("formatVersion") instanceof Number n ? n.intValue() : 1;

        Map<String, SchemaSnapshot.TopicSchema> topics = new TreeMap<>();
        if (root.get("topics") instanceof Map<?, ?> rawTopics) {
            for (Map.Entry<?, ?> e : rawTopics.entrySet()) {
                Map<String, Object> t = (Map<String, Object>) e.getValue();
                topics.put(String.valueOf(e.getKey()), new SchemaSnapshot.TopicSchema(asNullableString(t.get("payload"))));
            }
        }

        Map<String, SchemaSnapshot.WorkflowSchema> workflows = new TreeMap<>();
        if (root.get("workflows") instanceof Map<?, ?> rawWfs) {
            for (Map.Entry<?, ?> e : rawWfs.entrySet()) {
                Map<String, Object> w = (Map<String, Object>) e.getValue();
                Map<String, String> signals = new TreeMap<>();
                if (w.get("signals") instanceof Map<?, ?> rawSigs) {
                    for (Map.Entry<?, ?> se : rawSigs.entrySet()) {
                        signals.put(String.valueOf(se.getKey()), String.valueOf(se.getValue()));
                    }
                }
                List<String> stepResults = asStringList(w.get("stepResults"));
                workflows.put(
                    String.valueOf(e.getKey()),
                    new SchemaSnapshot.WorkflowSchema(
                        asNullableString(w.get("input")),
                        asNullableString(w.get("output")),
                        signals,
                        stepResults
                    )
                );
            }
        }

        Map<String, SchemaSnapshot.TypeSchema> types = new TreeMap<>();
        if (root.get("types") instanceof Map<?, ?> rawTypes) {
            for (Map.Entry<?, ?> e : rawTypes.entrySet()) {
                Map<String, Object> t = (Map<String, Object>) e.getValue();
                SchemaSnapshot.TypeKind kind = SchemaSnapshot.TypeKind.valueOf(String.valueOf(t.get("kind")));
                Map<String, SchemaSnapshot.FieldSchema> fields = new TreeMap<>();
                if (t.get("fields") instanceof Map<?, ?> rawFields) {
                    for (Map.Entry<?, ?> fe : rawFields.entrySet()) {
                        Map<String, Object> f = (Map<String, Object>) fe.getValue();
                        fields.put(
                            String.valueOf(fe.getKey()),
                            new SchemaSnapshot.FieldSchema(
                                String.valueOf(f.get("type")),
                                Boolean.TRUE.equals(f.get("nullable")),
                                asStringList(f.get("aliases"))
                            )
                        );
                    }
                }
                types.put(
                    String.valueOf(e.getKey()),
                    new SchemaSnapshot.TypeSchema(
                        kind,
                        fields,
                        asStringList(t.get("enumConstants")),
                        asStringList(t.get("permittedSubtypes"))
                    )
                );
            }
        }

        return new SchemaSnapshot(formatVersion, topics, workflows, types);
    }

    private static @Nullable String asNullableString(@Nullable Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private static List<String> asStringList(@Nullable Object value) {
        if (!(value instanceof List<?> raw)) {
            return List.of();
        }
        List<String> out = new ArrayList<>(raw.size());
        for (Object item : raw) {
            out.add(String.valueOf(item));
        }
        return out;
    }

    /** Minimal recursive-descent JSON parser for lockfiles. */
    private static final class JsonParser {
        private final String s;
        private int pos;

        JsonParser(String s) {
            this.s = s;
        }

        @Nullable Object parseValue() throws IOException {
            skipWs();
            if (pos >= s.length()) {
                throw new IOException("Unexpected end of JSON");
            }
            char c = s.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't' -> { expect("true"); yield true; }
                case 'f' -> { expect("false"); yield false; }
                case 'n' -> { expect("null"); yield null; }
                default -> parseNumber();
            };
        }

        private Map<String, @Nullable Object> parseObject() throws IOException {
            pos++; // '{'
            Map<String, @Nullable Object> map = new LinkedHashMap<>();
            skipWs();
            if (peek('}')) {
                pos++;
                return map;
            }
            while (true) {
                skipWs();
                String key = parseString();
                skipWs();
                expectChar(':');
                Object value = parseValue();
                map.put(key, value);
                skipWs();
                if (peek(',')) {
                    pos++;
                } else if (peek('}')) {
                    pos++;
                    return map;
                } else {
                    throw new IOException("Expected ',' or '}' at position " + pos);
                }
            }
        }

        private List<@Nullable Object> parseArray() throws IOException {
            pos++; // '['
            List<@Nullable Object> list = new ArrayList<>();
            skipWs();
            if (peek(']')) {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWs();
                if (peek(',')) {
                    pos++;
                } else if (peek(']')) {
                    pos++;
                    return list;
                } else {
                    throw new IOException("Expected ',' or ']' at position " + pos);
                }
            }
        }

        private String parseString() throws IOException {
            expectChar('"');
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= s.length()) {
                        throw new IOException("Unterminated escape in JSON string");
                    }
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        default -> sb.append(esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IOException("Unterminated JSON string");
        }

        private Number parseNumber() throws IOException {
            int start = pos;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            String token = s.substring(start, pos);
            try {
                return Long.parseLong(token);
            } catch (NumberFormatException e) {
                throw new IOException("Invalid JSON number: " + token, e);
            }
        }

        private void expect(String literal) throws IOException {
            if (!s.startsWith(literal, pos)) {
                throw new IOException("Expected '" + literal + "' at position " + pos);
            }
            pos += literal.length();
        }

        private void expectChar(char c) throws IOException {
            if (pos >= s.length() || s.charAt(pos) != c) {
                throw new IOException("Expected '" + c + "' at position " + pos);
            }
            pos++;
        }

        private boolean peek(char c) {
            return pos < s.length() && s.charAt(pos) == c;
        }

        private void skipWs() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) {
                pos++;
            }
        }
    }
}
