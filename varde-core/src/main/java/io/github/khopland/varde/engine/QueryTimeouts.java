package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.Objects;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Gives every statement made through a {@link DataSource} or {@link Connection} a
 * {@linkplain Statement#setQueryTimeout query timeout}, for callers that wait on an answer, such as an
 * operator's dashboard. Everything else goes straight to the wrapped object.
 */
public final class QueryTimeouts {

    private QueryTimeouts() {}

    /** The data source, whose statements fail once they have run for {@code timeout}, rounded up to seconds. */
    public static DataSource wrap(DataSource dataSource, Duration timeout) {
        return proxy(DataSource.class, dataSource, seconds(timeout));
    }

    /** The connection, whose statements fail once they have run for {@code timeout}, rounded up to seconds. */
    public static Connection wrap(Connection connection, Duration timeout) {
        return proxy(Connection.class, connection, seconds(timeout));
    }

    private static int seconds(Duration timeout) {
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("A query timeout must be positive, not " + timeout);
        }
        return Math.clamp(timeout.plusMillis(999).toSeconds(), 1, Integer.MAX_VALUE);
    }

    private static <T> T proxy(Class<T> type, T target, int seconds) {
        return type.cast(Proxy.newProxyInstance(
            QueryTimeouts.class.getClassLoader(), new Class<?>[] {type}, new Handler(target, seconds)));
    }

    private record Handler(Object target, int seconds) implements InvocationHandler {

        @Override
        @SuppressWarnings("ReferenceEquality") // a proxy equals only itself
        public @Nullable Object invoke(Object proxy, Method method, @Nullable Object[] args) throws Throwable {
            if (method.getName().equals("equals") && args != null && args.length == 1) {
                return proxy == args[0];
            }
            if (method.getName().equals("hashCode") && (args == null || args.length == 0)) {
                return System.identityHashCode(proxy);
            }
            Object result;
            try {
                result = method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            if (method.getName().equals("unwrap")) {
                return result;
            }
            if (result instanceof Connection connection) {
                return proxy(Connection.class, connection, seconds);
            }
            if (result instanceof Statement statement) {
                statement.setQueryTimeout(seconds);
            }
            return result;
        }
    }
}
