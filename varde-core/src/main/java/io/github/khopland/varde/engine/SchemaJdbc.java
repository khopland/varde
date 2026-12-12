package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Points JDBC objects at a non-default {@link SqlSchema}: every SQL string handed to
 * {@code prepareStatement}, {@code prepareCall}, or a plain {@link Statement}'s
 * {@code execute*}/{@code addBatch} is passed through {@link SqlSchema#render} first. Everything
 * else (including {@code unwrap}/{@code isWrapperFor}, so driver and pool introspection keep
 * working) goes straight to the wrapped object.
 *
 * <p>The default schema is never wrapped, so the default configuration has no proxy at all.
 */
final class SchemaJdbc {

    private SchemaJdbc() {}

    static DataSource wrap(DataSource dataSource, SqlSchema schema) {
        Handler existing = handlerOf(dataSource);
        if (existing != null) {
            if (existing.schema().equals(schema)) {
                return dataSource;
            }
            dataSource = (DataSource) existing.target();
        }
        if (schema.isDefault()) {
            return dataSource;
        }
        return proxy(DataSource.class, dataSource, schema);
    }

    static Connection wrap(Connection connection, SqlSchema schema) {
        Handler existing = handlerOf(connection);
        if (existing != null) {
            if (existing.schema().equals(schema)) {
                return connection;
            }
            connection = (Connection) existing.target();
        }
        if (schema.isDefault()) {
            return connection;
        }
        return proxy(Connection.class, connection, schema);
    }

    /** Returns the underlying connection if {@code connection} is a {@code SchemaJdbc} proxy. */
    static Connection unwrap(Connection connection) {
        Handler existing = handlerOf(connection);
        return existing != null ? (Connection) existing.target() : connection;
    }

    private static @Nullable Handler handlerOf(Object o) {
        if (Proxy.isProxyClass(o.getClass()) && Proxy.getInvocationHandler(o) instanceof Handler h) {
            return h;
        }
        return null;
    }

    @SuppressWarnings("ReferenceEquality") // a proxy equals only itself
    private static boolean same(Object a, @Nullable Object b) {
        return a == b;
    }

    private static <T> T proxy(Class<T> type, T target, SqlSchema schema) {
        Object p = Proxy.newProxyInstance(
            SchemaJdbc.class.getClassLoader(), new Class<?>[] {type}, new Handler(target, schema));
        return type.cast(p);
    }

    private record Handler(Object target, SqlSchema schema) implements InvocationHandler {

        @Override
        public @Nullable Object invoke(Object proxy, Method method, @Nullable Object[] args) throws Throwable {
            String name = method.getName();
            if (args != null && args.length > 0 && args[0] instanceof String sql && rewritesSql(name)) {
                args[0] = schema.render(sql);
            }
            if (name.equals("equals") && args != null && args.length == 1) {
                return same(proxy, args[0]);
            }
            if (name.equals("hashCode") && (args == null || args.length == 0)) {
                return System.identityHashCode(proxy);
            }
            Object result;
            try {
                result = method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            if (result instanceof Connection c) {
                return wrap(c, schema);
            }
            if (result instanceof Statement s && !(s instanceof PreparedStatement) && !(s instanceof CallableStatement)) {
                return proxy(Statement.class, s, schema);
            }
            return result;
        }

        private boolean rewritesSql(String method) {
            return switch (method) {
                case "prepareStatement", "prepareCall", "nativeSQL",
                     "execute", "executeQuery", "executeUpdate", "executeLargeUpdate", "addBatch" -> true;
                default -> false;
            };
        }
    }
}
