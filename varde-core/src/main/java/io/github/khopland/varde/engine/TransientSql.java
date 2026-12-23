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

    /** Whether Postgres answered that it did not commit, rather than not at all. */
    static boolean isRefused(@Nullable Throwable e) {
        return e instanceof SQLException sql && sql.getSQLState() != null && (!isTransient(e) || isGuaranteedRolledBack(e));
    }

    /**
     * The exception that says why there is no connection to be had: no server, no such database, a wrong password or no
     * room for one more. A pool's own exception only says that it waited, so the driver's goes before it.
     */
    static @Nullable SQLException unreachable(@Nullable Throwable throwable) {
        SQLException found = null;
        int depth = 0;
        for (Throwable cur = throwable; cur != null && depth++ < 32; cur = cur.getCause()) {
            if (cur instanceof SQLException sql && (sql instanceof SQLTransientConnectionException || isUnreachable(sql.getSQLState()))) {
                found = sql;
            }
        }
        return found;
    }

    private static boolean isUnreachable(@Nullable String state) {
        return state != null && (state.startsWith("08") || state.startsWith("28")
            || state.equals("3D000") || state.equals("53300") || state.equals("57P03"));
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
