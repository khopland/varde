package io.github.khopland.varde.engine;

import io.github.khopland.varde.VardeException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/** Runs the engine's database work, at most {@code maxDbInFlight} calls at a time. */
final class EngineTx {

    @FunctionalInterface
    interface Work<R extends @Nullable Object> {
        R run(Connection conn) throws SQLException;
    }

    private static final int ATTEMPTS = 4;

    private final VardeEngine engine;
    private final DataSource dataSource;
    final Semaphore slots;

    EngineTx(VardeEngine engine) {
        this(engine, engine.dataSource, new Semaphore(engine.config.maxDbInFlight()));
    }

    private EngineTx(VardeEngine engine, DataSource dataSource, Semaphore slots) {
        this.engine = engine;
        this.dataSource = dataSource;
        this.slots = slots;
    }

    EngineTx withQueryTimeout(Duration timeout) {
        return new EngineTx(engine, QueryTimeouts.wrap(engine.dataSource, timeout), slots);
    }

    /** Runs work whose statements, or pipelines of statements, each commit on their own. */
    <R extends @Nullable Object> R auto(Work<R> work) {
        return limited(true, new boolean[1], work);
    }

    <R extends @Nullable Object> R tx(Work<R> work) {
        return limited(false, new boolean[1], work);
    }

    /** Like {@link #auto} or {@link #tx}, but tries again after a transient failure that certainly committed nothing. */
    <R extends @Nullable Object> R retrying(boolean autoCommit, BooleanSupplier stop, Work<R> work) {
        long backoffMs = 25L;
        for (int attempt = 1; ; attempt++) {
            if (stop.getAsBoolean()) {
                throw new VardeException("Aborted database call because this node is fenced or closing");
            }
            boolean[] sent = new boolean[1];
            try {
                return limited(autoCommit, sent, work);
            } catch (VardeException e) {
                if (attempt == ATTEMPTS || !(sent[0] ? TransientSql.isGuaranteedRolledBack(e) : TransientSql.isTransient(e))) {
                    throw e;
                }
                VardeEngine.log.debug("Transient database error on attempt {}: {}", attempt, e.getMessage());
                EngineSupport.sleepQuietly(backoffMs);
                backoffMs *= 4;
            }
        }
    }

    /** Runs a statement on the heartbeat data source, which never waits for other work. */
    <R extends @Nullable Object> R heartbeat(Work<R> work) {
        return run(engine.heartbeatDataSource, true, new boolean[1], work);
    }

    private <R extends @Nullable Object> R limited(boolean autoCommit, boolean[] sent, Work<R> work) {
        try {
            slots.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted waiting for a database slot", e);
        }
        try {
            return run(dataSource, autoCommit, sent, work);
        } finally {
            slots.release();
        }
    }

    /** Sets {@code sent} once a failure no longer proves that nothing was committed. */
    static <R extends @Nullable Object> R run(DataSource dataSource, boolean autoCommit, boolean[] sent, Work<R> work) {
        try (Connection conn = dataSource.getConnection()) {
            boolean before = conn.getAutoCommit();
            if (before != autoCommit) {
                conn.setAutoCommit(autoCommit);
            }
            try {
                sent[0] = autoCommit;
                R result = work.run(conn);
                if (!autoCommit) {
                    sent[0] = true;
                    conn.commit();
                }
                return result;
            } catch (Throwable t) {
                if (!autoCommit) {
                    try {
                        conn.rollback();
                    } catch (SQLException e) {
                        t.addSuppressed(e);
                    }
                }
                throw t;
            } finally {
                if (before != autoCommit && !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(before);
                    } catch (SQLException ignored) {
                        // the pool discards the broken connection
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Database call failed: " + e.getMessage(), e);
        }
    }
}
