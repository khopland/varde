package io.github.khopland.varde.bench;

import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.Logger;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Counts database round trips through a {@link DataSource} and, optionally, adds a simulated network
 * round-trip time to each one, so a localhost benchmark shows what a cloud database (1-2 ms away)
 * would cost.
 *
 * <p>A round trip is one statement execution ({@code execute*}), {@code commit}, {@code rollback} or
 * savepoint call: what pgjdbc sends and waits for. Checking a connection out of the pool, preparing
 * a statement and building arrays do not reach the server and are not counted. {@code BEGIN} is sent
 * by pgjdbc together with the first statement of a transaction, so it is not counted either.
 *
 * <p>The delay is paid by the calling thread before the call, so it adds latency without holding any
 * database lock longer than the real call does; on a real network the server would see the statement
 * half an RTT later and answer half an RTT later.
 */
final class RoundTripDataSource implements DataSource {

    private static final Set<String> STATEMENT_ROUND_TRIPS = Set.of(
        "execute", "executeQuery", "executeUpdate", "executeLargeUpdate", "executeBatch", "executeLargeBatch");
    private static final Set<String> CONNECTION_ROUND_TRIPS = Set.of(
        "commit", "rollback", "setSavepoint", "releaseSavepoint");

    private final DataSource target;
    private final long rttNanos;
    private final AtomicLong roundTrips = new AtomicLong();

    RoundTripDataSource(DataSource target, Duration rtt) {
        this.target = target;
        this.rttNanos = rtt.toNanos();
    }

    /** Round trips made through this data source so far. */
    long roundTrips() {
        return roundTrips.get();
    }

    private void roundTrip() {
        roundTrips.incrementAndGet();
        if (rttNanos > 0) {
            long deadline = System.nanoTime() + rttNanos;
            long left;
            while ((left = deadline - System.nanoTime()) > 0) {
                LockSupport.parkNanos(left);
            }
        }
    }

    @Override
    public Connection getConnection() throws SQLException {
        return wrapConnection(target.getConnection());
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return wrapConnection(target.getConnection(username, password));
    }

    private Connection wrapConnection(Connection conn) {
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, new ConnectionHandler(conn));
    }

    private final class ConnectionHandler implements InvocationHandler {
        private final Connection conn;

        ConnectionHandler(Connection conn) {
            this.conn = conn;
        }

        @Override
        public @Nullable Object invoke(Object proxy, Method method, Object @Nullable [] args) throws Throwable {
            String name = method.getName();
            if (CONNECTION_ROUND_TRIPS.contains(name)) {
                roundTrip();
            }
            Object result = forward(conn, method, args);
            if (result instanceof CallableStatement cs) {
                return wrapStatement(cs, CallableStatement.class);
            }
            if (result instanceof PreparedStatement ps) {
                return wrapStatement(ps, PreparedStatement.class);
            }
            if (result instanceof Statement st) {
                return wrapStatement(st, Statement.class);
            }
            return result;
        }
    }

    private <S extends Statement> S wrapStatement(S statement, Class<S> type) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            if (STATEMENT_ROUND_TRIPS.contains(method.getName())) {
                roundTrip();
            }
            return forward(statement, method, args);
        }));
    }

    private static @Nullable Object forward(Object target, Method method, Object @Nullable [] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    @Override
    public PrintWriter getLogWriter() throws SQLException {
        return target.getLogWriter();
    }

    @Override
    public void setLogWriter(PrintWriter out) throws SQLException {
        target.setLogWriter(out);
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
        target.setLoginTimeout(seconds);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
        return target.getLoginTimeout();
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return target.getParentLogger();
    }

    /** Forwards to the wrapped pool, so Varde still sees its size and direct connection settings. */
    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        return iface.isInstance(this) ? iface.cast(this) : target.unwrap(iface);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
        return iface.isInstance(this) || target.isWrapperFor(iface);
    }
}
