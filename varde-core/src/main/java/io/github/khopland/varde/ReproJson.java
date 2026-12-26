package io.github.khopland.varde;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Minimal, zero-dependency RFC 8259 JSON tree, parser, and formatter for {@link ReproBundle} and {@link ReproRedactor}.
 */
public final class ReproJson {

    private ReproJson() {}

    /** A JSON value. */
    public sealed interface Value permits Obj, Arr, Str, Num, Bool, Null {

        default boolean isNull() {
            return this instanceof Null;
        }

        default Obj asObj() {
            if (this instanceof Obj obj) {
                return obj;
            }
            throw new IllegalArgumentException("Expected JSON object, got " + getClass().getSimpleName());
        }

        default Arr asArr() {
            if (this instanceof Arr arr) {
                return arr;
            }
            throw new IllegalArgumentException("Expected JSON array, got " + getClass().getSimpleName());
        }

        default String asString() {
            if (this instanceof Str str) {
                return str.value();
            }
            throw new IllegalArgumentException("Expected JSON string, got " + getClass().getSimpleName());
        }

        default long asLong() {
            if (this instanceof Num num) {
                return num.longValue();
            }
            throw new IllegalArgumentException("Expected JSON number, got " + getClass().getSimpleName());
        }

        default int asInt() {
            if (this instanceof Num num) {
                return num.intValue();
            }
            throw new IllegalArgumentException("Expected JSON number, got " + getClass().getSimpleName());
        }

        default boolean asBool() {
            if (this instanceof Bool bool) {
                return bool.value();
            }
            throw new IllegalArgumentException("Expected JSON boolean, got " + getClass().getSimpleName());
        }
    }

    /** A JSON object preserving field insertion order. */
    public record Obj(Map<String, Value> fields) implements Value {
        public Obj {
            Map<String, Value> copy = new LinkedHashMap<>(fields.size());
            fields.forEach((k, v) -> copy.put(Objects.requireNonNull(k, "key"), Objects.requireNonNull(v, "value")));
            fields = Collections.unmodifiableMap(copy);
        }

        public @Nullable Value get(String key) {
            return fields.get(key);
        }

        public @Nullable String stringOrNull(String key) {
            Value v = fields.get(key);
            return v == null || v instanceof Null ? null : v.asString();
        }

        public String requireString(String key) {
            Value v = fields.get(key);
            if (v == null || v instanceof Null) {
                throw new IllegalArgumentException("Missing required field '" + key + "'");
            }
            return v.asString();
        }

        public @Nullable Long longOrNull(String key) {
            Value v = fields.get(key);
            return v == null || v instanceof Null ? null : v.asLong();
        }

        public @Nullable Integer intOrNull(String key) {
            Value v = fields.get(key);
            return v == null || v instanceof Null ? null : v.asInt();
        }

        public long requireLong(String key) {
            Value v = fields.get(key);
            if (v == null || v instanceof Null) {
                throw new IllegalArgumentException("Missing required field '" + key + "'");
            }
            return v.asLong();
        }

        public int requireInt(String key) {
            Value v = fields.get(key);
            if (v == null || v instanceof Null) {
                throw new IllegalArgumentException("Missing required field '" + key + "'");
            }
            return v.asInt();
        }

        public boolean boolOrFalse(String key) {
            Value v = fields.get(key);
            return v != null && !(v instanceof Null) && v.asBool();
        }

        public @Nullable Obj objOrNull(String key) {
            Value v = fields.get(key);
            return v == null || v instanceof Null ? null : v.asObj();
        }

        public @Nullable Arr arrOrNull(String key) {
            Value v = fields.get(key);
            return v == null || v instanceof Null ? null : v.asArr();
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private final Map<String, Value> map = new LinkedHashMap<>();

            public Builder put(String key, @Nullable Value value) {
                map.put(key, value == null ? Null.INSTANCE : value);
                return this;
            }

            public Builder put(String key, @Nullable String value) {
                map.put(key, value == null ? Null.INSTANCE : new Str(value));
                return this;
            }

            public Builder put(String key, long value) {
                map.put(key, Num.of(value));
                return this;
            }

            public Builder put(String key, @Nullable Long value) {
                map.put(key, value == null ? Null.INSTANCE : Num.of(value));
                return this;
            }

            public Builder put(String key, @Nullable Integer value) {
                map.put(key, value == null ? Null.INSTANCE : Num.of(value));
                return this;
            }

            public Builder put(String key, boolean value) {
                map.put(key, value ? Bool.TRUE : Bool.FALSE);
                return this;
            }

            public Obj build() {
                return new Obj(map);
            }
        }
    }

    /** A JSON array. */
    public record Arr(List<Value> items) implements Value {
        public Arr {
            items = List.copyOf(items);
        }
    }

    /** A JSON string. */
    public record Str(String value) implements Value {
        public Str {
            Objects.requireNonNull(value, "value");
        }
    }

    /** A JSON number preserving its exact textual representation. */
    public record Num(String raw) implements Value {
        public Num {
            Objects.requireNonNull(raw, "raw");
        }

        public static Num of(long value) {
            return new Num(Long.toString(value));
        }

        public static Num of(double value) {
            return new Num(Double.toString(value));
        }

        public long longValue() {
            try {
                return Long.parseLong(raw);
            } catch (NumberFormatException e) {
                return new BigDecimal(raw).longValueExact();
            }
        }

        public int intValue() {
            return Math.toIntExact(longValue());
        }

        public double doubleValue() {
            return Double.parseDouble(raw);
        }
    }

    /** A JSON boolean. */
    public record Bool(boolean value) implements Value {
        public static final Bool TRUE = new Bool(true);
        public static final Bool FALSE = new Bool(false);
    }

    /** The JSON null literal. */
    public record Null() implements Value {
        public static final Null INSTANCE = new Null();
    }

    /** Parses a JSON text into a {@link Value}. */
    public static Value parse(String json) {
        Objects.requireNonNull(json, "json");
        Parser parser = new Parser(json);
        Value value = parser.parseValue();
        parser.skipWhitespace();
        if (parser.pos != json.length()) {
            throw new IllegalArgumentException("Unexpected trailing character at offset " + parser.pos);
        }
        return value;
    }

    /** Formats a {@link Value} as compact JSON. */
    public static String write(Value value) {
        StringBuilder sb = new StringBuilder(128);
        append(sb, Objects.requireNonNull(value, "value"), -1);
        return sb.toString();
    }

    /** Formats a {@link Value} as 2-space indented JSON for human-diffable repro bundles. */
    public static String writePretty(Value value) {
        StringBuilder sb = new StringBuilder(256);
        append(sb, Objects.requireNonNull(value, "value"), 0);
        sb.append('\n');
        return sb.toString();
    }

    private static void append(StringBuilder sb, Value value, int indent) {
        switch (value) {
            case Null _ -> sb.append("null");
            case Bool b -> sb.append(b.value() ? "true" : "false");
            case Num n -> sb.append(n.raw());
            case Str s -> appendString(sb, s.value());
            case Arr a -> {
                if (a.items().isEmpty()) {
                    sb.append("[]");
                    return;
                }
                sb.append('[');
                int nextIndent = indent < 0 ? -1 : indent + 2;
                for (int i = 0; i < a.items().size(); i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    if (nextIndent >= 0) {
                        sb.append('\n');
                        appendIndent(sb, nextIndent);
                    }
                    append(sb, a.items().get(i), nextIndent);
                }
                if (indent >= 0) {
                    sb.append('\n');
                    appendIndent(sb, indent);
                }
                sb.append(']');
            }
            case Obj o -> {
                if (o.fields().isEmpty()) {
                    sb.append("{}");
                    return;
                }
                sb.append('{');
                int nextIndent = indent < 0 ? -1 : indent + 2;
                boolean first = true;
                for (Map.Entry<String, Value> entry : o.fields().entrySet()) {
                    if (!first) {
                        sb.append(',');
                    }
                    first = false;
                    if (nextIndent >= 0) {
                        sb.append('\n');
                        appendIndent(sb, nextIndent);
                    }
                    appendString(sb, entry.getKey());
                    sb.append(nextIndent >= 0 ? ": " : ":");
                    append(sb, entry.getValue(), nextIndent);
                }
                if (indent >= 0) {
                    sb.append('\n');
                    appendIndent(sb, indent);
                }
                sb.append('}');
            }
        }
    }

    private static void appendIndent(StringBuilder sb, int spaces) {
        for (int i = 0; i < spaces; i++) {
            sb.append(' ');
        }
    }

    private static void appendString(StringBuilder sb, String s) {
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

    private static final class Parser {
        private final String s;
        private int pos;
        private int depth;
        private static final int MAX_DEPTH = 256;

        Parser(String s) {
            this.s = s;
        }

        Value parseValue() {
            skipWhitespace();
            if (pos >= s.length()) {
                throw new IllegalArgumentException("Unexpected end of JSON");
            }
            char c = s.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> new Str(parseString());
                case 't' -> parseLiteral("true", Bool.TRUE);
                case 'f' -> parseLiteral("false", Bool.FALSE);
                case 'n' -> parseLiteral("null", Null.INSTANCE);
                default -> {
                    if (c == '-' || (c >= '0' && c <= '9')) {
                        yield parseNumber();
                    }
                    throw new IllegalArgumentException("Unexpected character '" + c + "' at offset " + pos);
                }
            };
        }

        private Obj parseObject() {
            if (++depth > MAX_DEPTH) {
                throw new IllegalArgumentException("JSON nesting too deep");
            }
            pos++; // '{'
            skipWhitespace();
            Map<String, Value> map = new LinkedHashMap<>();
            if (peek('}')) {
                pos++;
                depth--;
                return new Obj(map);
            }
            while (true) {
                skipWhitespace();
                if (!peek('"')) {
                    throw new IllegalArgumentException("Expected string key at offset " + pos);
                }
                String key = parseString();
                skipWhitespace();
                expect(':');
                Value val = parseValue();
                map.put(key, val);
                skipWhitespace();
                if (peek('}')) {
                    pos++;
                    depth--;
                    return new Obj(map);
                }
                expect(',');
            }
        }

        private Arr parseArray() {
            if (++depth > MAX_DEPTH) {
                throw new IllegalArgumentException("JSON nesting too deep");
            }
            pos++; // '['
            skipWhitespace();
            List<Value> list = new ArrayList<>();
            if (peek(']')) {
                pos++;
                depth--;
                return new Arr(list);
            }
            while (true) {
                list.add(parseValue());
                skipWhitespace();
                if (peek(']')) {
                    pos++;
                    depth--;
                    return new Arr(list);
                }
                expect(',');
            }
        }

        private String parseString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= s.length()) {
                        throw new IllegalArgumentException("Unterminated escape sequence");
                    }
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > s.length()) {
                                throw new IllegalArgumentException("Incomplete unicode escape at offset " + pos);
                            }
                            sb.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                            pos += 4;
                        }
                        default -> throw new IllegalArgumentException("Invalid escape '\\" + esc + "' at offset " + pos);
                    }
                } else if (c < 0x20) {
                    throw new IllegalArgumentException("Unescaped control character in string at offset " + (pos - 1));
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private Num parseNumber() {
            int start = pos;
            if (peek('-')) {
                pos++;
            }
            if (pos >= s.length()) {
                throw new IllegalArgumentException("Invalid number at offset " + start);
            }
            if (s.charAt(pos) == '0') {
                pos++;
            } else if (isDigit(s.charAt(pos))) {
                while (pos < s.length() && isDigit(s.charAt(pos))) {
                    pos++;
                }
            } else {
                throw new IllegalArgumentException("Invalid number at offset " + start);
            }
            if (peek('.')) {
                pos++;
                if (pos >= s.length() || !isDigit(s.charAt(pos))) {
                    throw new IllegalArgumentException("Invalid decimal fraction at offset " + pos);
                }
                while (pos < s.length() && isDigit(s.charAt(pos))) {
                    pos++;
                }
            }
            if (peek('e') || peek('E')) {
                pos++;
                if (peek('+') || peek('-')) {
                    pos++;
                }
                if (pos >= s.length() || !isDigit(s.charAt(pos))) {
                    throw new IllegalArgumentException("Invalid exponent at offset " + pos);
                }
                while (pos < s.length() && isDigit(s.charAt(pos))) {
                    pos++;
                }
            }
            return new Num(s.substring(start, pos));
        }

        private Value parseLiteral(String literal, Value value) {
            if (!s.startsWith(literal, pos)) {
                throw new IllegalArgumentException("Expected '" + literal + "' at offset " + pos);
            }
            pos += literal.length();
            return value;
        }

        private void skipWhitespace() {
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        private boolean peek(char expected) {
            return pos < s.length() && s.charAt(pos) == expected;
        }

        private void expect(char expected) {
            if (pos >= s.length() || s.charAt(pos) != expected) {
                throw new IllegalArgumentException("Expected '" + expected + "' at offset " + pos);
            }
            pos++;
        }

        private static boolean isDigit(char c) {
            return c >= '0' && c <= '9';
        }
    }
}
