package io.github.khopland.varde.junit;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Optional seeded latency/jitter wrapper for test {@link DataSource}s, activated by
 * {@code -Dvarde.test.jdbcJitterMs=<N>} (with optional {@code -Dvarde.test.jdbcJitterSeed=<long>}).
 *
 * <p>Injecting small random delays before JDBC statement executions and commits surfaces timing races between
 * background engine loops (heartbeats, committers, LISTEN/NOTIFY, housekeeping) that CPU starvation alone misses.
 */
final class JdbcJitter {

    static final String JITTER_MS_PROPERTY = "varde.test.jdbcJitterMs";
    static final String JITTER_SEED_PROPERTY = "varde.test.jdbcJitterSeed";

    private JdbcJitter() {}

    static long configuredMaxJitterMs() {
        return Math.max(0L, Long.getLong(JITTER_MS_PROPERTY, 0L));
    }

    static long configuredSeed() {
        return Long.getLong(JITTER_SEED_PROPERTY, 0x56A2DE_42L);
    }

    /** Creates a {@link PGSimpleDataSource} wrapped with seeded jitter. */
    static DataSource pgDataSource(String host, int port, String db, long maxJitterMs, long seed) {
        PGSimpleDataSource pg = new PGSimpleDataSource();
        pg.setServerNames(new String[] {host});
        pg.setPortNumbers(new int[] {port});
        pg.setDatabaseName(db);
        pg.setUser("postgres");
        pg.setPassword("");
        return wrap(pg, maxJitterMs, seed);
    }

    /** Wraps {@code target} to park for {@code [0, maxJitterMs]} ms on JDBC statement execution and commit. */
    static DataSource wrap(DataSource target, long maxJitterMs, long seed) {
        if (maxJitterMs <= 0) {
            return target;
        }
        long maxNanos = TimeUnit.MILLISECONDS.toNanos(maxJitterMs);
        AtomicLong state = new AtomicLong(seed != 0 ? seed : 0x9E3779B97F4A7C15L);
        return (DataSource) Proxy.newProxyInstance(
            JdbcJitter.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (_, method, args) -> {
                if ("unwrap".equals(method.getName()) && args != null && args.length == 1
                        && args[0] instanceof Class<?> iface && iface.isInstance(target)) {
                    return target;
                }
                if ("isWrapperFor".equals(method.getName()) && args != null && args.length == 1
                        && args[0] instanceof Class<?> iface && iface.isInstance(target)) {
                    return true;
                }
                Object result = invoke(method, target, args);
                if ("getConnection".equals(method.getName()) && result instanceof Connection conn) {
                    return wrapConnection(conn, maxNanos, state);
                }
                return result;
            });
    }

    private static Connection wrapConnection(Connection target, long maxNanos, AtomicLong state) {
        return (Connection) Proxy.newProxyInstance(
            JdbcJitter.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) -> {
                String name = method.getName();
                if ("unwrap".equals(name) || "isWrapperFor".equals(name)) {
                    return invoke(method, target, args);
                }
                if ("commit".equals(name)) {
                    jitter(maxNanos, state);
                }
                Object result = invoke(method, target, args);
                if (result instanceof PreparedStatement ps) {
                    return wrapStatement(ps, PreparedStatement.class, maxNanos, state);
                }
                if (result instanceof Statement st) {
                    return wrapStatement(st, Statement.class, maxNanos, state);
                }
                return result;
            });
    }

    private static <S extends Statement> S wrapStatement(
        S target, Class<S> type, long maxNanos, AtomicLong state
    ) {
        Object proxy = Proxy.newProxyInstance(
            JdbcJitter.class.getClassLoader(),
            new Class<?>[] {type},
            (_, method, args) -> {
                String name = method.getName();
                if (name.startsWith("execute")) {
                    jitter(maxNanos, state);
                }
                return invoke(method, target, args);
            });
        return type.cast(proxy);
    }

    private static void jitter(long maxNanos, AtomicLong state) {
        if (Thread.currentThread().isInterrupted()) {
            return;
        }
        long next = state.updateAndGet(x -> {
            long z = x + 0x9E3779B97F4A7C15L;
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            return z ^ (z >>> 31);
        });
        long delay = Long.remainderUnsigned(next, maxNanos + 1);
        if (delay > 0) {
            LockSupport.parkNanos(delay);
        }
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
