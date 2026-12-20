package io.github.khopland.varde.engine;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * Tiny zero-dependency JSON encoder/decoder for flat {@code Map<String, String>} headers.
 */
final class HeadersJson {

    private HeadersJson() {}

    static @Nullable String encodeNullable(Map<String, String> map) {
        if (map.isEmpty()) {
            return null;
        }
        return encode(map);
    }

    static String encode(Map<String, String> map) {
        if (map.isEmpty()) {
            return "{}";
        }
        StringBuilder sb = new StringBuilder(64);
        sb.append('{');
        boolean first = true;
        for (Map.Entry<String, String> entry : map.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            appendString(sb, entry.getKey());
            sb.append(':');
            appendString(sb, entry.getValue());
        }
        sb.append('}');
        return sb.toString();
    }

    /** {@code json} (an encoded object, or null for none) with {@code key} set to {@code value}. */
    static String with(@Nullable String json, String key, String value) {
        Map<String, String> map = new LinkedHashMap<>(decode(json));
        map.put(key, value);
        return encode(map);
    }

    static Map<String, String> decode(@Nullable String json) {
        if (json == null || json.isBlank() || json.equals("{}")) {
            return Map.of();
        }
        Parser p = new Parser(json);
        return Collections.unmodifiableMap(p.parseObject());
    }

    private static void appendString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\0' -> throw new IllegalArgumentException("Header keys and values must not contain NUL characters");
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

        Parser(String s) {
            this.s = s;
        }

        Map<String, String> parseObject() {
            skipWs();
            expect('{');
            Map<String, String> result = new LinkedHashMap<>();
            skipWs();
            if (peek() == '}') {
                pos++;
                return result;
            }
            while (true) {
                skipWs();
                String key = parseString();
                skipWs();
                expect(':');
                skipWs();
                String value = parseScalarValue();
                if (value != null) {
                    result.put(key, value);
                }
                skipWs();
                char next = peek();
                if (next == ',') {
                    pos++;
                } else if (next == '}') {
                    pos++;
                    return result;
                } else {
                    throw new IllegalArgumentException("Unexpected character in JSON headers at " + pos);
                }
            }
        }

        private @Nullable String parseScalarValue() {
            char c = peek();
            if (c == '"') {
                return parseString();
            }
            if (c == '[' || c == '{') {
                return parseNestedJson();
            }
            int start = pos;
            while (pos < s.length()) {
                char cur = s.charAt(pos);
                if (cur == ',' || cur == '}' || Character.isWhitespace(cur)) {
                    break;
                }
                pos++;
            }
            String raw = s.substring(start, pos);
            return "null".equals(raw) ? null : raw;
        }

        private String parseNestedJson() {
            int start = pos;
            int depth = 0;
            boolean inString = false;
            boolean escaped = false;
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (inString) {
                    if (escaped) {
                        escaped = false;
                    } else if (c == '\\') {
                        escaped = true;
                    } else if (c == '"') {
                        inString = false;
                    }
                } else {
                    if (c == '"') {
                        inString = true;
                    } else if (c == '[' || c == '{') {
                        depth++;
                    } else if (c == ']' || c == '}') {
                        depth--;
                        if (depth == 0) {
                            return s.substring(start, pos);
                        }
                    }
                }
            }
            throw new IllegalArgumentException("Unterminated nested JSON value at " + start);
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
                        throw new IllegalArgumentException("Unterminated escape in JSON headers");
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
                                throw new IllegalArgumentException("Truncated \\u escape in JSON headers at " + pos);
                            }
                            int codePoint = 0;
                            for (int k = 0; k < 4; k++) {
                                char hc = s.charAt(pos + k);
                                int d;
                                if (hc >= '0' && hc <= '9') {
                                    d = hc - '0';
                                } else if (hc >= 'a' && hc <= 'f') {
                                    d = 10 + (hc - 'a');
                                } else if (hc >= 'A' && hc <= 'F') {
                                    d = 10 + (hc - 'A');
                                } else {
                                    throw new IllegalArgumentException("Invalid hex digit in \\u escape at " + (pos + k));
                                }
                                codePoint = (codePoint << 4) | d;
                            }
                            pos += 4;
                            sb.append((char) codePoint);
                        }
                        default -> throw new IllegalArgumentException("Invalid escape \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated string in JSON headers");
        }

        private void skipWs() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) {
                pos++;
            }
        }

        private char peek() {
            if (pos >= s.length()) {
                throw new IllegalArgumentException("Unexpected end of JSON headers");
            }
            return s.charAt(pos);
        }

        private void expect(char expected) {
            char actual = peek();
            if (actual != expected) {
                throw new IllegalArgumentException("Expected '" + expected + "' at " + pos + " but got '" + actual + "'");
            }
            pos++;
        }
    }
}
