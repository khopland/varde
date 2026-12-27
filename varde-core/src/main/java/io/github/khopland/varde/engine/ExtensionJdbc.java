package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * JDBC helpers for Varde's own extension modules ({@code varde-feed}, {@code varde-workflow}, {@code varde-recurring},
 * {@code varde-resilience}). Internal: not part of the public API.
 *
 * <p>A transaction commits when its work returns and rolls back on any throwable, which is rethrown as it is; a
 * failure to roll back or to restore auto-commit is added to it as suppressed, or ignored, and never replaces it.
 * Methods that take a {@link DataSource} wrap an {@link SQLException} in a {@link VardeException} with the given
 * message.
 */
public final class ExtensionJdbc {

    private ExtensionJdbc() {}

    /** Work on a connection that returns a result. */
    @FunctionalInterface
    public interface SqlWork<R extends @Nullable Object> {
        R run(Connection conn) throws SQLException;
    }

    /** Work on a connection that may also throw a checked exception of its own, such as a feed handler's. */
    @FunctionalInterface
    public interface CheckedWork<R extends @Nullable Object, X extends Exception> {
        R run(Connection conn) throws X;
    }

    /** Work on a connection that returns nothing. */
    @FunctionalInterface
    public interface SqlAction {
        void run(Connection conn) throws SQLException;
    }

    /** Runs {@code work} in one transaction on a connection of its own. */
    public static <R extends @Nullable Object> R inTransaction(DataSource dataSource, String failure, SqlWork<R> work) {
        try (Connection conn = dataSource.getConnection()) {
            return inTransaction(conn, work);
        } catch (SQLException e) {
            throw new VardeException(failure, e);
        }
    }

    /** Runs {@code action} in one transaction on a connection of its own. */
    public static void inTransactionVoid(DataSource dataSource, String failure, SqlAction action) {
        try (Connection conn = dataSource.getConnection()) {
            inTransaction(conn, c -> {
                action.run(c);
                return Boolean.TRUE;
            });
        } catch (SQLException e) {
            throw new VardeException(failure, e);
        }
    }

    /**
     * Runs {@code work} in one transaction on {@code conn}, then gives the connection back the auto-commit mode it
     * had.
     */
    public static <R extends @Nullable Object> R inTransaction(Connection conn, SqlWork<R> work) throws SQLException {
        return inTransactionChecked(conn, work::run);
    }

    /**
     * Runs {@code work} in one transaction on {@code conn}, as {@link #inTransaction(Connection, SqlWork)} does, for
     * work that may also throw a checked exception of its own; whatever it throws is rethrown as it is.
     */
    public static <R extends @Nullable Object, X extends Exception> R inTransactionChecked(Connection conn, CheckedWork<R, X> work)
        throws X, SQLException {
        boolean autoCommit = conn.getAutoCommit();
        conn.setAutoCommit(false);
        try {
            R result = work.run(conn);
            conn.commit();
            return result;
        } catch (Throwable t) {
            rollbackQuietly(conn, t);
            throw t;
        } finally {
            restoreAutoCommit(conn, autoCommit);
        }
    }

    /** Runs {@code work} with auto-commit on, so each statement commits on its own. */
    public static <R extends @Nullable Object> R inAutoCommit(DataSource dataSource, String failure, SqlWork<R> work) {
        try {
            return inAutoCommit(dataSource, work);
        } catch (SQLException e) {
            throw new VardeException(failure, e);
        }
    }

    /** Runs {@code work} with auto-commit on, so each statement commits on its own, and lets SQL failures through. */
    public static <R extends @Nullable Object> R inAutoCommit(DataSource dataSource, SqlWork<R> work) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            if (!autoCommit) {
                conn.setAutoCommit(true);
            }
            try {
                return work.run(conn);
            } finally {
                if (!autoCommit) {
                    restoreAutoCommit(conn, false);
                }
            }
        }
    }

    /** Reads a UTF-8 resource on {@code owner}'s class path, such as a schema script. */
    public static String loadSqlResource(Class<?> owner, String resource) {
        try (InputStream in = owner.getResourceAsStream(resource)) {
            if (in == null) {
                throw new VardeException("Missing SQL resource: " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read SQL resource: " + resource, e);
        }
    }

    /** How many connections a pool may have, how many of them are in use now, and how many callers wait for one. */
    public record PoolUse(int most, long active, long waiting) {}

    /** The use of a HikariCP or Agroal pool, also behind a wrapper; empty if it is another one or doesn't measure. */
    public static Optional<PoolUse> poolUse(DataSource dataSource) {
        OptionalInt most = PoolInfo.maximumSize(dataSource);
        return most.isEmpty() ? Optional.empty()
            : PoolInfo.use(dataSource).map(use -> new PoolUse(most.getAsInt(), use.active(), use.waiting()));
    }

    /** Encodes flat headers as the JSON object the {@code headers} columns hold ({@code {}} when empty). */
    public static String headersJson(Map<String, String> headers) {
        return HeadersJson.encode(headers);
    }

    /** Reads what {@link #headersJson} wrote; null is an empty map. */
    public static Map<String, String> headers(@Nullable String json) {
        return HeadersJson.decode(json);
    }

    /** Rolls back after {@code primary} ended a transaction; a failure to roll back is added to it as suppressed. */
    public static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            conn.rollback();
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    /** For {@code finally} blocks: a broken connection must not replace the failure that broke it. */
    public static void restoreAutoCommit(Connection conn, boolean autoCommit) {
        try {
            conn.setAutoCommit(autoCommit);
        } catch (SQLException ignored) {
            // the pool discards a broken connection
        }
    }
}
