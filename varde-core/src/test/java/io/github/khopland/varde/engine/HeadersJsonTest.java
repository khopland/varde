package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HeadersJsonTest {

    @Test
    void givesBackEveryCharacter() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("plain", "a b");
        headers.put("quote\" and \\backslash", "{\"nested\": \"json\", \"n\": [1]}");
        headers.put("control", "\u0001\b\f\n\r\t\u001f end");
        headers.put("beyond ascii", "blåbær \uD83E\uDED0 $1 \u007f");
        headers.put("", "");
        assertThat(HeadersJson.decode(HeadersJson.encode(headers))).containsExactlyEntriesOf(headers);
    }

    @Test
    void writesJson() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("a", "x\"y");
        headers.put("b", "1\n \u001f!");
        assertThat(HeadersJson.encode(headers)).isEqualTo("{\"a\":\"x\\\"y\",\"b\":\"1\\u000a \\u001f!\"}");
        assertThat(HeadersJson.encode(Map.of())).isEqualTo("{}");
        assertThat(HeadersJson.encodeNullable(Map.of())).isNull();
        assertThat(HeadersJson.encodeNullable(Map.of("a", "b"))).isEqualTo("{\"a\":\"b\"}");
    }

    /** Postgres writes jsonb with other spaces and escapes than Varde, and an application may have put anything in it. */
    @Test
    void readsWhatPostgresAndOthersWrite() {
        assertThat(HeadersJson.decode("{\"text\": \"\\b\\f\\n\\r\\t\\/\\\\\\u00e5\", \"number\": -1.5, \"yes\": true, \"none\": null, \"word\": \"null\"}"))
            .containsExactly(Map.entry("text", "\b\f\n\r\t/\\å"), Map.entry("number", "-1.5"), Map.entry("yes", "true"),
                Map.entry("word", "null"));
        assertThat(HeadersJson.decode(null)).isEmpty();
        assertThat(HeadersJson.decode("{}")).isEmpty();
    }

    @Test
    void addsOneOrReplacesIt() {
        assertThat(HeadersJson.with(null, "a", "1")).isEqualTo("{\"a\":\"1\"}");
        assertThat(HeadersJson.with("{\"a\": \"1\", \"b\": \"2\"}", "a", "3")).isEqualTo("{\"a\":\"3\",\"b\":\"2\"}");
    }

    @Test
    void refusesWhatPostgresCannotStore() {
        assertThatThrownBy(() -> HeadersJson.encode(Map.of("a", "x\0"))).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("NUL");
        assertThatThrownBy(() -> HeadersJson.encode(Map.of("\0", "x"))).isInstanceOf(IllegalArgumentException.class);
    }
}
