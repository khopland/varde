package io.github.khopland.varde.engine;

import io.github.khopland.varde.VardeException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/** Runs the engine's database work, at most {@link EngineConfig#databaseSlots} calls at a time. */
final class EngineTx {

    @FunctionalInterface
    interface Work<R extends @Nullable Object> {
        R run(Connection conn) throws SQLException;
    }

    private static final int ATTEMPTS = 4;
    private static final long MAX_BACKOFF_MS = 1_000L;

    private final VardeEngine engine;
    private final DataSource dataSource;
    final Semaphore slots;
    final ConnectionWaits waits;

    EngineTx(VardeEngine engine) {
        this(engine, engine.dataSource, new Semaphore(engine.config.databaseSlots()),
            new ConnectionWaits(engine.config.dataSource()));
    }

    private EngineTx(VardeEngine engine, DataSource dataSource, Semaphore slots, ConnectionWaits waits) {
        this.engine = engine;
        this.dataSource = dataSource;
        this.slots = slots;
        this.waits = waits;
    }

    EngineTx withQueryTimeout(Duration timeout) {
        return new EngineTx(engine, QueryTimeouts.wrap(engine.dataSource, timeout), slots, waits);
    }

    /** One call at a time, which waits for none of the engine's others. */
    EngineTx aside(Duration timeout) {
        return new EngineTx(engine, QueryTimeouts.wrap(engine.dataSource, timeout), new Semaphore(1), waits);
    }

    /** Runs work whose statements, or pipelines of statements, each commit on their own. */
    <R extends @Nullable Object> R auto(Work<R> work) {
        return limited(true, new Attempt(), work);
    }

    <R extends @Nullable Object> R tx(Work<R> work) {
        return limited(false, new Attempt(), work);
    }

    /** Like {@link #auto} or {@link #tx}, but tries again after a transient failure that certainly committed nothing. */
    <R extends @Nullable Object> R retrying(boolean autoCommit, BooleanSupplier stop, Work<R> work) {
        return retrying(autoCommit, stop, Duration.ZERO, work);
    }

    /**
     * Also tries again for up to {@code outage} while the database is out of reach. The work may then have been committed
     * before, without an answer, so it must change nothing when it runs again.
     */
    <R extends @Nullable Object> R retrying(boolean autoCommit, BooleanSupplier stop, Duration outage, Work<R> work) {
        long start = System.nanoTime();
        long backoffMs = 25L;
        boolean waiting = false;
        for (int attempt = 1; ; attempt++) {
            if (stop.getAsBoolean()) {
                throw new VardeException("Aborted database call because this node is fenced or closing");
            }
            Attempt made = new Attempt();
            try {
                return limited(autoCommit, made, work);
            } catch (RuntimeException e) { // a commit hook may wrap the error of a broken connection in one of its own
                boolean unreachable = made.disconnected && !Thread.currentThread().isInterrupted()
                    && System.nanoTime() - start < outage.toNanos();
                boolean transientError = e instanceof VardeException && attempt < ATTEMPTS
                    && (made.sent ? TransientSql.isGuaranteedRolledBack(e) : TransientSql.isTransient(e));
                if (!unreachable && !transientError) {
                    throw e;
                }
                if (unreachable && attempt >= ATTEMPTS && !waiting) {
                    waiting = true;
                    VardeEngine.log.warn("The database is out of reach; finished tasks wait to be committed: {}", e.toString());
                }
                VardeEngine.log.debug("Transient database error on attempt {}: {}", attempt, e.getMessage());
                EngineSupport.sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 4, MAX_BACKOFF_MS);
            }
        }
    }

    /** Runs a statement on the heartbeat data source, which never waits for other work. */
    <R extends @Nullable Object> R heartbeat(Work<R> work) {
        return run(engine.heartbeatDataSource::getConnection, true, new Attempt(), work);
    }

    private <R extends @Nullable Object> R limited(boolean autoCommit, Attempt attempt, Work<R> work) {
        try {
            slots.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted waiting for a database slot", e);
        }
        try {
            return run(() -> waits.connect(dataSource), autoCommit, attempt, work);
        } finally {
            slots.release();
        }
    }

    /** What is known about a call that failed. */
    static final class Attempt {
        /** The failure does not prove that nothing was committed. */
        private boolean sent;
        /** There was no connection to be had, or it broke. An error from anything else that the work calls is not this. */
        private boolean disconnected = true;
    }

    @FunctionalInterface
    interface Connections {
        Connection connect() throws SQLException;
    }

    static <R extends @Nullable Object> R run(Connections connections, boolean autoCommit, Attempt attempt, Work<R> work) {
        try (Connection conn = connections.connect()) {
            attempt.disconnected = false;
            boolean before = conn.getAutoCommit();
            if (before != autoCommit) {
                conn.setAutoCommit(autoCommit);
            }
            try {
                attempt.sent = autoCommit;
                R result = work.run(conn);
                if (!autoCommit) {
                    attempt.sent = true;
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
                attempt.disconnected = conn.isClosed();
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
