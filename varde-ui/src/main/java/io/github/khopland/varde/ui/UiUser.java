package io.github.khopland.varde.ui;

import java.util.Objects;

/**
 * Someone who uses the dashboard, as {@link VardeUiServer.Builder#users} finds out from a request.
 *
 * @param name what they are called in the log of changes and in what they pause, discard or limit
 * @param mayChange whether they may do more than look
 * @param seesPayloads whether they are shown the payloads of tasks, workflow runs and feed entries. Everyone sees
 *     identifiers, headers and errors with their stack traces. The log lines of failed attempts count as payloads
 */
public record UiUser(String name, boolean mayChange, boolean seesPayloads) {

    public UiUser {
        if (Objects.requireNonNull(name, "name").isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
    }

    /** May do and see everything. */
    public static UiUser operator(String name) {
        return new UiUser(name, true, true);
    }

    /** May look at everything but payloads, and change nothing. */
    public static UiUser viewer(String name) {
        return new UiUser(name, false, false);
    }
}
