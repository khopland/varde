package io.github.khopland.varde.ui;

import java.util.Map;

/** What an API request is answered with. */
record UiAnswer(int status, String json) {

    static final UiAnswer NOT_FOUND = error(404, "not_found");

    static UiAnswer ok(String json) {
        return new UiAnswer(200, json);
    }

    static UiAnswer json(Object value) {
        return ok(UiJson.write(value));
    }

    /** One field, which says what an action did. */
    static UiAnswer done(String field, Object value) {
        return ok(UiJson.write(Map.of(field, value)));
    }

    static UiAnswer error(int status, String error) {
        return new UiAnswer(status, UiJson.write(Map.of("error", error)));
    }
}
