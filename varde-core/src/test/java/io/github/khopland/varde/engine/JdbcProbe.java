package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

/**
 * Test double around a real {@link DataSource}: counts statement executions and commits, and lets a test run code
 * right before or after a statement executes, to hit a race window or to fail the statement.
 */
final class JdbcProbe {

    private static final Set<String> EXECUTE = Set.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate");

    /** Called around each execution with the SQL that was prepared. What it throws reaches the engine. */
    @FunctionalInterface
    interface Hook {
        Hook NONE = _ -> {};

        void on(String sql) throws Exception;
    }

    volatile Hook before = Hook.NONE;
    volatile Hook after = Hook.NONE;
    volatile Hook onCommit = Hook.NONE;
    final AtomicInteger commits = new AtomicInteger();
    /** The connection that a hook was last called for on this thread, so that the hook can break it. */
    final ThreadLocal<Connection> connection = new ThreadLocal<>();

    DataSource wrap(DataSource delegate) {
        return proxy(DataSource.class, (method, args) -> {
            Object result = invoke(delegate, method, args);
            return result instanceof Connection conn ? wrap(conn) : result;
        });
    }

    Connection wrap(Connection delegate) {
        return proxy(Connection.class, (method, args) -> {
            Object result = invoke(delegate, method, args);
            if (method.getName().equals("commit")) {
                commits.incrementAndGet();
                onCommit.on("COMMIT");
            }
            if (method.getName().equals("prepareStatement") && result instanceof PreparedStatement ps) {
                return wrap(ps, (String) args[0]);
            }
            return result;
        });
    }

    private PreparedStatement wrap(PreparedStatement delegate, String sql) {
        return proxy(PreparedStatement.class, (method, args) -> {
            if (!EXECUTE.contains(method.getName())) {
                return invoke(delegate, method, args);
            }
            connection.set(delegate.getConnection());
            before.on(sql);
            Object result = invoke(delegate, method, args);
            after.on(sql);
            return result;
        });
    }

    private interface Call {
        Object on(Method method, Object[] args) throws Throwable;
    }

    private static <T> T proxy(Class<T> type, Call call) {
        return type.cast(Proxy.newProxyInstance(
            type.getClassLoader(), new Class<?>[] { type }, (_, method, args) -> call.on(method, args)));
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
