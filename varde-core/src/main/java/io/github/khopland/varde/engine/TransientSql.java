package io.github.khopland.varde.engine;

import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;

import org.jspecify.annotations.Nullable;

/**
 * Classifies transient PostgreSQL errors that are safe to retry with backoff outside {@code dbInFlight}.
 */
final class TransientSql {

    private TransientSql() {}

    static boolean isTransient(@Nullable Throwable throwable) {
        return matches(throwable, false);
    }

    /**
     * Returns {@code true} only for transient SQL failures where PostgreSQL guarantees the transaction
     * did not commit (safe to retry even after a write statement or {@code COMMIT} was sent).
     * Excludes {@code 08*} connection drops and shutdown errors whose commit outcome is ambiguous.
     */
    static boolean isGuaranteedRolledBack(@Nullable Throwable throwable) {
        return matches(throwable, true);
    }

    private static boolean matches(@Nullable Throwable throwable, boolean guaranteedRolledBackOnly) {
        Throwable cur = throwable;
        int depth = 0;
        while (cur != null && depth++ < 32) {
            if (cur instanceof SQLException sql) {
                SQLException next = sql;
                int chain = 0;
                while (next != null && chain++ < 32) {
                    if (next instanceof SQLTransactionRollbackException
                            || (!guaranteedRolledBackOnly && next instanceof SQLTransientConnectionException)
                            || (guaranteedRolledBackOnly
                                ? isGuaranteedRolledBackState(next.getSQLState())
                                : isTransientState(next.getSQLState()))) {
                        return true;
                    }
                    next = next.getNextException();
                }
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

    static boolean isGuaranteedRolledBackState(@Nullable String state) {
        if (state == null || state.length() < 2) {
            return false;
        }
        return switch (state) {
            case "40001", // serialization_failure
                 "40P01", // deadlock_detected
                 "53300", // too_many_connections
                 "55P03", // lock_not_available
                 "57P03"  // cannot_connect_now
                -> true;
            default -> false;
        };
    }
}
