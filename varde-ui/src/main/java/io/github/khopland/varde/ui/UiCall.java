package io.github.khopland.varde.ui;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A request to the dashboard's API.
 *
 * @param body what a {@code POST} carries, as text: empty if nothing
 * @param route the path after {@code /api/} with {@code *} for its second part, which names a task, topic and so on:
 *     {@code topics/*}{@code /pause}. Empty if a part is missing
 * @param name that second part, or empty
 * @param body what a {@code POST} carries, as UTF-8 text, or null if nothing
 */
record UiCall(UiUser user, String path, @Nullable String query, String route, String name, @Nullable String body) {

    private static final String PREFIX = "/api/";

    static UiCall of(UiUser user, String path, @Nullable String query) {
        return of(user, path, query, null);
    }

    static UiCall of(UiUser user, String path, @Nullable String query, @Nullable String body) {
        List<String> parts = Arrays.asList(path.substring(PREFIX.length()).split("/", -1));
        if (parts.contains("")) {
            return new UiCall(user, path, query, "", "", body);
        }
        if (parts.size() == 1) {
            return new UiCall(user, path, query, parts.getFirst(), "", body);
        }
        String name = UiHttp.decodePathSegment(parts.get(1));
        parts.set(1, "*");
        return new UiCall(user, path, query, String.join("/", parts), name, body);
    }

    /** The name, which must be a number. */
    long id() {
        return Long.parseLong(name);
    }

    /** Null if it is absent or blank. */
    @Nullable String param(String key) {
        String value = UiHttp.parseQueryParam(query, key);
        return value == null || value.isBlank() ? null : value;
    }

    String param(String key, String otherwise) {
        return Objects.requireNonNullElse(param(key), otherwise);
    }

    @Nullable Instant instant(String key) {
        return UiHttp.parseQueryInstant(query, key);
    }

    /** How many rows to show at most, or tasks to change: {@code limit} from 1 to 500. */
    int limit(int otherwise) {
        return UiHttp.parseQueryInt(query, "limit", otherwise);
    }

    /** Why the user does this, if they said. */
    @Nullable String reason() {
        String reason = param("reason");
        return reason == null ? null : reason.strip();
    }
}
