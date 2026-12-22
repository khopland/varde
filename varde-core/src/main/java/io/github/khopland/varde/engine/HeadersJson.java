package io.github.khopland.varde.engine;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/** Headers and system meta as flat JSON objects of strings. */
final class HeadersJson {

    private static final String STRING = "\"([^\"\\\\]*+(?:\\\\.[^\"\\\\]*+)*+)\"";
    /** A key with a string, or with a number or boolean that someone else wrote. */
    private static final Pattern ENTRY = Pattern.compile(STRING + "\\s*:\\s*(?:" + STRING + "|([^\\s,}\"\\[{]+))");
    private static final Pattern ESCAPE = Pattern.compile("\\\\(?:u(\\p{XDigit}{4})|(.))");

    private HeadersJson() {}

    static @Nullable String encodeNullable(Map<String, String> map) {
        return map.isEmpty() ? null : encode(map);
    }

    static String encode(Map<String, String> map) {
        StringBuilder sb = new StringBuilder(64);
        map.forEach((key, value) -> {
            sb.append(sb.isEmpty() ? '{' : ',');
            appendString(sb, key);
            sb.append(':');
            appendString(sb, value);
        });
        return sb.isEmpty() ? "{}" : sb.append('}').toString();
    }

    static String with(@Nullable String json, String key, String value) {
        Map<String, String> map = new LinkedHashMap<>(decode(json));
        map.put(key, value);
        return encode(map);
    }

    static Map<String, String> decode(@Nullable String json) {
        if (json == null || json.length() <= 2) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>();
        Matcher m = ENTRY.matcher(json);
        while (m.find()) {
            String text = m.group(2);
            String value = text != null ? unescape(text) : m.group(3);
            if (text != null || !"null".equals(value)) {
                out.put(unescape(m.group(1)), value);
            }
        }
        return Collections.unmodifiableMap(out);
    }

    private static void appendString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\0') {
                throw new IllegalArgumentException("Header keys and values must not contain NUL characters");
            } else if (c == '"' || c == '\\') {
                sb.append('\\').append(c);
            } else if (c < 0x20) {
                sb.append(String.format("\\u%04x", (int) c));
            } else {
                sb.append(c);
            }
        }
        sb.append('"');
    }

    private static String unescape(String s) {
        return s.indexOf('\\') < 0 ? s : ESCAPE.matcher(s).replaceAll(m -> Matcher.quoteReplacement(
            m.group(1) != null ? String.valueOf((char) Integer.parseInt(m.group(1), 16)) : switch (m.group(2)) {
                case "b" -> "\b";
                case "f" -> "\f";
                case "n" -> "\n";
                case "r" -> "\r";
                case "t" -> "\t";
                default -> m.group(2);
            }));
    }
}
