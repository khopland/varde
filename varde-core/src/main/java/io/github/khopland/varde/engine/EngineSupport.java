package io.github.khopland.varde.engine;

import java.sql.SQLException;
import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/** Stateless helpers shared by the engine components. */
final class EngineSupport {
    private EngineSupport() {}

    /** M-11: StackOverflowError is recoverable per-task; OOM/InternalError remain fatal. */
    static boolean isFatalError(Throwable t) {
        return t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
    }

    static boolean isFencedSqlError(VardeException e) {
        Throwable cause = e.getCause();
        return cause instanceof SQLException sql && PostgresProtocol.SQLSTATE_FENCED.equals(sql.getSQLState());
    }

    static Duration clampDelay(Duration d) {
        if (d.isNegative()) {
            return Duration.ZERO;
        }
        return d.compareTo(VardeEngine.MAX_SAFE_DELAY) > 0 ? VardeEngine.MAX_SAFE_DELAY : d;
    }

    static void validateNoNul(String value, String field) {
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(field + " must not contain NUL characters");
        }
    }

    /** H1 fix: strips NUL characters rejected by Postgres text columns and bounds length. */
    static String formatError(Throwable t) {
        return formatError(null, t);
    }

    static String formatError(@Nullable String step, Throwable t) {
        String msg = t.getMessage();
        String prefix = step != null ? "[step:" + step + "] " : "";
        String base = prefix + t.getClass().getName() + (msg != null ? ": " + msg : "");
        if (base.indexOf('\0') >= 0) {
            base = base.replace("\0", "");
        }
        return base.length() > 2000 ? base.substring(0, 2000) : base;
    }

    static String formatReason(String reason) {
        String r = reason.indexOf('\0') >= 0 ? reason.replace("\0", "") : reason;
        return r.length() > 2000 ? r.substring(0, 2000) : r;
    }

    static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** A maintenance lease older than this is presumed abandoned (its node died mid-run) and is taken over. */
    static final Duration MAINTENANCE_LEASE_STALE_AFTER = Duration.ofHours(6);

    /**
     * Indexes smaller than this are never rebuilt for bloat alone: a high-churn queue's normal working set
     * sits in the tens of MiB while {@code reltuples} is tiny, so rebuilding below this floor buys nothing
     * and stalls concurrent claims.
     */
    static final long REINDEX_MIN_BYTES = 64L * 1024 * 1024;
    /** Stand-in decision reported for a row the handler never decided (it is retried uncounted). */
    static final Decision MISSING_DECISION =
        Decision.retryUncounted(Duration.ZERO, new VardeException("Missing handler decision"));

    static Duration sinceNanos(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }
}
