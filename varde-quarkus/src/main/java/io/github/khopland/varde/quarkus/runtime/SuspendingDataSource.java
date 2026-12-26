package io.github.khopland.varde.quarkus.runtime;

import java.io.PrintWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.logging.Logger;
import javax.sql.DataSource;

import jakarta.transaction.InvalidTransactionException;
import jakarta.transaction.SystemException;
import jakarta.transaction.Transaction;
import jakarta.transaction.TransactionManager;

/**
 * Suspends the transaction on this thread from when Varde takes a connection for work of its own until it closes it.
 * Agroal refuses such work otherwise.
 */
public final class SuspendingDataSource implements DataSource {
    private final DataSource target;
    private final TransactionManager transactions;

    SuspendingDataSource(DataSource target, TransactionManager transactions) {
        this.target = target;
        this.transactions = transactions;
    }

    @Override
    public Connection getConnection() throws SQLException {
        Transaction suspended;
        try {
            suspended = transactions.suspend();
        } catch (SystemException e) {
            throw new SQLException(e);
        }
        if (suspended == null) {
            return target.getConnection();
        }
        Connection connection;
        try {
            connection = target.getConnection();
        } catch (SQLException | RuntimeException e) {
            resume(suspended);
            throw e;
        }
        boolean[] closed = {false};
        return (Connection) Proxy.newProxyInstance(SuspendingDataSource.class.getClassLoader(), new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
                try {
                    return method.invoke(connection, args);
                } catch (InvocationTargetException e) {
                    throw e.getTargetException();
                } finally {
                    if (method.getName().equals("close") && !closed[0]) {
                        closed[0] = true;
                        resume(suspended);
                    }
                }
            });
    }

    private void resume(Transaction suspended) throws SQLException {
        try {
            transactions.resume(suspended);
        } catch (SystemException | InvalidTransactionException e) {
            throw new SQLException(e);
        }
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return target.getConnection(username, password);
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
    public Logger getParentLogger() {
        return Logger.getLogger("varde");
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        return type.isInstance(target) ? type.cast(target) : target.unwrap(type);
    }

    @Override
    public boolean isWrapperFor(Class<?> type) throws SQLException {
        return type.isInstance(target) || target.isWrapperFor(type);
    }
}
