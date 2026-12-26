package io.github.khopland.varde.quarkus.runtime;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;

import org.jspecify.annotations.Nullable;

/** Keeps those who are lent a connection from ending its transaction. */
public final class NonClosing implements InvocationHandler {
    private final Connection target;

    private NonClosing(Connection target) {
        this.target = target;
    }

    /** The same connection, but {@code close} does nothing, and what would end the transaction fails. */
    public static Connection of(Connection target) {
        return (Connection) Proxy.newProxyInstance(NonClosing.class.getClassLoader(), new Class<?>[] {Connection.class},
            new NonClosing(target));
    }

    @Override
    public @Nullable Object invoke(Object proxy, Method method, @Nullable Object @Nullable [] args) throws Throwable {
        switch (method.getName()) {
            case "close" -> {
                return null;
            }
            case "commit", "setAutoCommit", "rollback" -> throw new SQLException(
                "The transaction is Varde's: don't commit it, roll it back or change auto-commit in onCommit()");
            default -> {
                try {
                    return method.invoke(target, args);
                } catch (InvocationTargetException e) {
                    throw e.getTargetException();
                }
            }
        }
    }
}
