package io.github.khopland.varde.flow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Why a run failed or got stuck, as stored in {@code flow_run.error_json}. Stored as plain text, also when the run's
 * payloads are encrypted, so keep personal data out of exception messages.
 *
 * @param type       the exception's class name
 * @param message    the exception's message
 * @param stackTrace the exception's stack trace, truncated
 */
public record FlowError(String type, @Nullable String message, @Nullable String stackTrace) {

    public FlowError {
        Objects.requireNonNull(type, "type");
    }

    @Override
    public String toString() {
        return message == null ? type : type + ": " + message;
    }
}
