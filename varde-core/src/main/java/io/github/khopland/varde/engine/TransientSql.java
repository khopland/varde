package io.github.khopland.varde.engine;

import java.sql.SQLException;

import org.jspecify.annotations.Nullable;

/**
 * Classifies transient PostgreSQL errors that are safe to retry with backoff outside {@code dbInFlight}.
 */
final class TransientSql {

    private TransientSql() {}

    static boolean isTransient(@Nullable Throwable throwable) {
        Throwable cur = throwable;
        while (cur != null) {
            if (cur instanceof SQLException sql && isTransientState(sql.getSQLState())) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    static boolean isTransientState(@Nullable String state) {
        if (state == null || state.length() < 2) {
            return false;
        }
        // Class 08: connection exceptions
        if (state.startsWith("08")) {
            return true;
        }
        return switch (state) {
            case "40001", // serialization_failure
                 "40P01", // deadlock_detected
                 "53300", // too_many_connections
                 "55P03", // lock_not_available
                 "57P01", // admin_shutdown
                 "57P02", // crash_shutdown
                 "57P03"  // cannot_connect_now
                -> true;
            default -> false;
        };
    }
}
