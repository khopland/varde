package io.github.khopland.varde.junit;

import io.github.khopland.varde.engine.EngineTestHooks;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PSQLState;

/** Tells a listener of each statement and commit on the connections of a {@link DataSource}, and lets it make them fail. */
final class JdbcObserver {

    /** {@code sql} is null for a commit. */
    record Call(@Nullable String sql) {}

    interface Listener {
        /** Whether nothing that this thread does may reach the database any more. */
        default boolean isDead() {
            return false;
        }

        /** An {@link SQLException} from this is what the caller gets. It ends the transaction, as in Postgres. */
        void before(Call call) throws SQLException;

        default void after(Call call) {}
    }

    /** The tools of the test kit that are at work in this JVM. Connections are only wrapped meanwhile. */
    private static final AtomicInteger AT_WORK = new AtomicInteger();

    private JdbcObserver() {}

    static void begin() {
        AT_WORK.incrementAndGet();
    }

    static void end() {
        AT_WORK.decrementAndGet();
    }

    /** A connection for the test kit: it tells the {@link JdbcProbe} of the task whose code uses it. */
    static Connection forTasks(Connection connection) {
        boolean isObserved = Proxy.isProxyClass(connection.getClass())
            && Proxy.getInvocationHandler(connection) instanceof Handler handler && handler.listener == TaskListener.INSTANCE;
        return isObserved || AT_WORK.get() == 0 ? connection : wrap(connection, TaskListener.INSTANCE);
    }

    private enum TaskListener implements Listener {
        INSTANCE;

        @Override
        public boolean isDead() {
            try {
                EngineTestHooks.checkAlive();
                return false;
            } catch (SimulatedCrash _) {
                return true;
            }
        }

        @Override
        public void before(Call call) throws SQLException {
            EngineTestHooks.Here here = EngineTestHooks.here();
            if (here != null && here.probe() instanceof JdbcProbe probe) {
                probe.before(here.tasks(), call);
            }
        }

        @Override
        public void after(Call call) {
            EngineTestHooks.Here here = EngineTestHooks.here();
            if (here != null && here.probe() instanceof JdbcProbe probe) {
                probe.after(here.tasks(), call);
            }
        }
    }

    static DataSource wrap(DataSource target, Listener listener) {
        return eachConnection(target, connection -> wrap(connection, listener));
    }

    private static DataSource eachConnection(DataSource target, UnaryOperator<Connection> connections) {
        return proxy(DataSource.class, target, null, (method, args) -> {
            Object result = invoke(method, target, args);
            return result instanceof Connection connection ? connections.apply(connection) : result;
        });
    }

    static DataSource forTasks(DataSource target) {
        return eachConnection(target, JdbcObserver::forTasks);
    }

    static Connection wrap(Connection target, Listener listener) {
        return new ObservedConnection(target, listener).proxy;
    }

    private static final class ObservedConnection {
        private final Connection target;
        private final Listener listener;
        private final Connection proxy;
        /** The transaction got an error, so it can only roll back. */
        private volatile boolean aborted;

        ObservedConnection(Connection target, Listener listener) {
            this.target = target;
            this.listener = listener;
            this.proxy = proxy(Connection.class, target, listener, this::call);
        }

        private @Nullable Object call(Method method, @Nullable Object @Nullable [] args) throws Throwable {
            switch (method.getName()) {
                case "commit" -> {
                    observed(new Call(null), () -> invoke(method, target, args));
                    return null;
                }
                case "setAutoCommit" -> {
                    // That would commit what a dead node had not
                    if ((aborted || listener.isDead()) && !target.isClosed() && !target.getAutoCommit()) {
                        target.rollback();
                    }
                    aborted = false;
                }
                case "rollback" -> aborted = false;
                case "close" -> {
                    // An interrupted virtual thread that gives a connection back to HikariCP may spin there until a thread that
                    // has got another one goes on. With one CPU that never happens, and lost leases interrupt all that runs
                    boolean interrupted = Thread.interrupted();
                    try {
                        return invoke(method, target, args);
                    } finally {
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
                default -> { }
            }
            Object result = invoke(method, target, args);
            String sql = args != null && args.length > 0 && args[0] instanceof String text ? text : null;
            return switch (result) {
                case CallableStatement statement -> statement(CallableStatement.class, statement, sql);
                case PreparedStatement statement -> statement(PreparedStatement.class, statement, sql);
                case Statement statement -> statement(Statement.class, statement, sql);
                case null, default -> result;
            };
        }

        private <S extends Statement> S statement(Class<S> type, S statement, @Nullable String prepared) {
            return JdbcObserver.proxy(type, statement, null, (method, args) -> {
                if (method.getName().equals("getConnection")) {
                    return proxy;
                }
                if (!method.getName().startsWith("execute")) {
                    return invoke(method, statement, args);
                }
                String sql = args != null && args.length > 0 && args[0] instanceof String text ? text : prepared;
                return observed(new Call(sql == null ? "a batch of statements" : sql), () -> invoke(method, statement, args));
            });
        }

        private @Nullable Object observed(Call call, Invocation invocation) throws Throwable {
            if (aborted) {
                if (call.sql() == null) {
                    target.rollback();
                    aborted = false;
                }
                throw new SQLException("The transaction got an error before, so it can only roll back",
                    PSQLState.IN_FAILED_SQL_TRANSACTION.getState());
            }
            try {
                listener.before(call);
            } catch (SQLException e) {
                aborted = !target.getAutoCommit();
                if (aborted && call.sql() == null) {
                    target.rollback();
                    aborted = false;
                }
                throw e;
            }
            Object result = invocation.run();
            listener.after(call);
            return result;
        }
    }

    private interface Invocation {
        @Nullable Object run() throws Throwable;
    }

    interface Interceptor {
        @Nullable Object call(Method method, @Nullable Object @Nullable [] args) throws Throwable;
    }

    /** What stands in for {@code target}. {@code unwrap} goes past it. */
    static <T> T proxy(Class<T> type, T target, @Nullable Listener listener, Interceptor interceptor) {
        return type.cast(Proxy.newProxyInstance(
            JdbcObserver.class.getClassLoader(), new Class<?>[] {type}, new Handler(target, listener, interceptor)));
    }

    private record Handler(Object target, @Nullable Listener listener, Interceptor interceptor) implements InvocationHandler {
        @Override
        public @Nullable Object invoke(Object proxy, Method method, @Nullable Object @Nullable [] args) throws Throwable {
            Object first = args != null && args.length == 1 ? args[0] : null;
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "equals" -> isSame(proxy, first);
                    case "hashCode" -> System.identityHashCode(proxy);
                    default -> target.toString();
                };
            }
            boolean isTarget = first instanceof Class<?> wanted && wanted.isInstance(target);
            if (isTarget && method.getName().equals("isWrapperFor")) {
                return true;
            }
            if (isTarget && method.getName().equals("unwrap")) {
                return target;
            }
            return interceptor.call(method, args);
        }
    }

    @SuppressWarnings("ReferenceEquality") // a proxy equals only itself
    private static boolean isSame(Object a, @Nullable Object b) {
        return a == b;
    }

    static @Nullable Object invoke(Method method, Object target, @Nullable Object @Nullable [] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
