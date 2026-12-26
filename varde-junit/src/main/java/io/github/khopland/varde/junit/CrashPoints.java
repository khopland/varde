package io.github.khopland.varde.junit;

import io.github.khopland.varde.engine.EngineTestHooks;
import java.sql.Connection;
import java.util.Objects;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/**
 * Tells a {@link CrashTest} where the code of a task does something that it can't see by itself, such as a call to another
 * system. Use it in the fakes that a test gives to its handlers:
 *
 * {@snippet :
 * PaymentGateway gateway = CrashPoints.wrap(PaymentGateway.class, new FakeGateway());
 * }
 *
 * <p>Outside of a crash test, and on threads that Varde does not know to work for a task, this does nothing. A handler gives
 * its own threads what they need with {@link io.github.khopland.varde.TopicScope#capture()}.
 */
public final class CrashPoints {

    private CrashPoints() {}

    /** The node may die here. */
    public static void mark(String name) {
        EngineTestHooks.reached("at \"%s\"", Objects.requireNonNull(name, "name"));
    }

    /** Runs {@code call}. The node may die before and after it. */
    public static <R extends @Nullable Object, X extends Throwable> R call(String name, ScopedValue.CallableOp<R, X> call) throws X {
        EngineTestHooks.reached("before %s", Objects.requireNonNull(name, "name"));
        R result = call.call();
        EngineTestHooks.reached("after %s", name);
        return result;
    }

    /** Returns a {@code type} that calls {@code target}. The node may die before and after each call. */
    public static <T> T wrap(Class<T> type, T target) {
        if (!type.isInterface()) {
            throw new IllegalArgumentException(type.getName() + " is not an interface. Use CrashPoints.call(...) in your fake instead");
        }
        return JdbcObserver.proxy(type, Objects.requireNonNull(target, "target"), null, (method, args) ->
            CrashPoints.<@Nullable Object, Throwable>call(type.getSimpleName() + "." + method.getName() + "(…)",
                () -> JdbcObserver.invoke(method, target, args)));
    }

    /**
     * Lets the test kit see the statements on a {@link DataSource} of your own. {@code VardeExtension.create()} and
     * {@code @VardeTest} do this for you. Varde and the handlers must both use what this returns.
     */
    public static DataSource observe(DataSource dataSource) {
        return JdbcObserver.forTasks(Objects.requireNonNull(dataSource, "dataSource"));
    }

    /** {@link #observe(DataSource)} for a {@link DataSource} class of your own, which gives each connection to this. */
    public static Connection observe(Connection connection) {
        return JdbcObserver.forTasks(Objects.requireNonNull(connection, "connection"));
    }
}
