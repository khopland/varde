package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/** Connection and transaction helpers: retry on transient errors, roll back on any Throwable, and refuse new work while draining unless allowed. */
final class EngineTx {

    private final VardeEngine engine;

    EngineTx(VardeEngine engine) {
        this.engine = engine;
    }

    // -----------------------------------------------------------------------
    // Transaction helpers (C1 rollback on Throwable, H3 allow commits during drain)
    // -----------------------------------------------------------------------
    <R> R inTransactionRetrying(DataSource ds, boolean allowDuringDrain, SqlWork<R> work) {
        return inTransactionRetrying(ds, allowDuringDrain, true, work);
    }

    <R> R inTransactionRetrying(DataSource ds, boolean allowDuringDrain, boolean synchronousCommit, SqlWork<R> work) {
        long backoffMs = 25L;
        for (int attempt = 1; ; attempt++) {
            if (engine.healthReporter.isFenced() || engine.closed.get() || (!allowDuringDrain && engine.draining.get())) {
                throw new VardeException("Aborted DB retry because node is fenced or closing");
            }
            boolean[] ambiguousCommit = new boolean[1];
            try {
                return inTransaction(ds, synchronousCommit, work, ambiguousCommit);
            } catch (VardeException e) {
                boolean retryable = ambiguousCommit[0]
                    ? TransientSql.isGuaranteedRolledBack(e)
                    : TransientSql.isTransient(e);
                if (attempt >= 4 || !retryable || engine.healthReporter.isFenced() || engine.closed.get()
                    || (!allowDuringDrain && engine.draining.get())) {
                    throw e;
                }
                VardeEngine.log.debug("Transient DB error on attempt {}, backing off {}ms: {}", attempt, backoffMs, e.getMessage());
                EngineSupport.sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 500L);
            }
        }
    }

    /**
     * Retrying single-statement variant of {@link #inTransactionRetrying}: runs {@code work} with
     * {@code autoCommit = true}, so the statement's own implicit transaction commits with its result and
     * no separate {@code COMMIT} round trip is paid.
     *
     * <p>Only for work that is atomic on its own: exactly one data-modifying SQL statement (optionally
     * followed by read-only statements). Postgres rolls back a failed auto-committed statement as a whole,
     * so a known-rolled-back transient failure leaves nothing behind; ambiguous post-send connection drops
     * ({@code 08*}) are not retried because the statement may have already committed.
     */
    <R> R inAutoCommitRetrying(DataSource ds, boolean allowDuringDrain, SqlWork<R> work) {
        long backoffMs = 25L;
        for (int attempt = 1; ; attempt++) {
            if (engine.healthReporter.isFenced() || engine.closed.get() || (!allowDuringDrain && engine.draining.get())) {
                throw new VardeException("Aborted DB retry because node is fenced or closing");
            }
            boolean[] ambiguousCommit = new boolean[1];
            try {
                return inAutoCommit(ds, work, ambiguousCommit);
            } catch (VardeException e) {
                boolean retryable = ambiguousCommit[0]
                    ? TransientSql.isGuaranteedRolledBack(e)
                    : TransientSql.isTransient(e);
                if (attempt >= 4 || !retryable || engine.healthReporter.isFenced() || engine.closed.get()
                    || (!allowDuringDrain && engine.draining.get())) {
                    throw e;
                }
                VardeEngine.log.debug("Transient DB error on attempt {}, backing off {}ms: {}", attempt, backoffMs, e.getMessage());
                EngineSupport.sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 500L);
            }
        }
    }

    void inTransactionVoidRetrying(DataSource ds, boolean allowDuringDrain, SqlAction action) {
        inTransactionVoidRetrying(ds, allowDuringDrain, true, action);
    }

    void inTransactionVoidRetrying(DataSource ds, boolean allowDuringDrain, boolean synchronousCommit, SqlAction action) {
        inTransactionRetrying(ds, allowDuringDrain, synchronousCommit, conn -> {
            action.run(conn);
            return Boolean.TRUE;
        });
    }

    void inTransactionVoid(DataSource ds, SqlAction action) {
        inTransaction(ds, true, conn -> {
            action.run(conn);
            return Boolean.TRUE;
        });
    }

    <R> R inTransaction(DataSource ds, SqlWork<R> work) {
        return inTransaction(ds, true, work);
    }

    <R> R inTransaction(DataSource ds, boolean synchronousCommit, SqlWork<R> work) {
        return inTransaction(ds, synchronousCommit, work, null);
    }

    private <R> R inTransaction(DataSource ds, boolean synchronousCommit, SqlWork<R> work, boolean @Nullable [] ambiguousCommit) {
        boolean acquired = false;
        try {
            engine.dbInFlight.acquire();
            acquired = true;
            return inTransactionDirect(ds, synchronousCommit, work, ambiguousCommit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted waiting for DB slot", e);
        } finally {
            if (acquired) {
                engine.dbInFlight.release();
            }
        }
    }

    <R> R inAutoCommit(DataSource ds, SqlWork<R> work) {
        return inAutoCommit(ds, work, null);
    }

    private <R> R inAutoCommit(DataSource ds, SqlWork<R> work, boolean @Nullable [] ambiguousCommit) {
        boolean acquired = false;
        try {
            engine.dbInFlight.acquire();
            acquired = true;
            return inAutoCommitDirect(ds, work, ambiguousCommit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted waiting for DB slot", e);
        } finally {
            if (acquired) {
                engine.dbInFlight.release();
            }
        }
    }

    /**
     * Runs {@code work} with {@code autoCommit = true}: every statement commits on its own, with no
     * separate {@code BEGIN}/{@code COMMIT} round trip. Only for work whose statements are each atomic and
     * safe to commit independently (the single-statement heartbeat, the fenced housekeeping phases, FIFO
     * claim and E1 completeAndClaim, single-statement pushes).
     */
    <R> R inAutoCommitDirect(DataSource ds, SqlWork<R> work) {
        return inAutoCommitDirect(ds, work, null);
    }

    private <R> R inAutoCommitDirect(DataSource ds, SqlWork<R> work, boolean @Nullable [] ambiguousCommit) {
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try {
                if (ambiguousCommit != null) {
                    ambiguousCommit[0] = true;
                }
                return work.run(conn);
            } finally {
                if (!prevAuto && !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(false);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Database statement failed: " + e.getMessage(), e);
        }
    }

    <R> R inTransactionDirect(DataSource ds, SqlWork<R> work) {
        return inTransactionDirect(ds, true, work, null);
    }

    <R> R inTransactionDirect(DataSource ds, boolean synchronousCommit, SqlWork<R> work) {
        return inTransactionDirect(ds, synchronousCommit, work, null);
    }

    /**
     * C1 fix: catches {@link Throwable} (not just {@link SQLException}) so any {@link RuntimeException}
     * from a {@link CommitHook}, decoder, or observer rolls back cleanly BEFORE restoring autoCommit.
     */
    private <R> R inTransactionDirect(
        DataSource ds, boolean synchronousCommit, SqlWork<R> work, boolean @Nullable [] ambiguousCommit
    ) {
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean committed = false;
            try {
                if (!synchronousCommit) {
                    try (Statement st = conn.createStatement()) {
                        st.execute("SET LOCAL synchronous_commit = off");
                    }
                }
                R result = work.run(conn);
                if (ambiguousCommit != null) {
                    ambiguousCommit[0] = true;
                }
                conn.commit();
                committed = true;
                return result;
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof SQLException sql) {
                    throw new VardeException("Database transaction failed: " + sql.getMessage(), sql);
                }
                throw t;
            } finally {
                if (committed || !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(prevAuto);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Database transaction failed: " + e.getMessage(), e);
        }
    }

    @FunctionalInterface
    interface SqlWork<R> {
        R run(Connection conn) throws SQLException;
    }

    @FunctionalInterface
    interface SqlAction {
        void run(Connection conn) throws SQLException;
    }
}
