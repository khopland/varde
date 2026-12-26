package io.github.khopland.varde.quarkus.runtime;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.function.Consumer;

import javax.sql.DataSource;

import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.VardeException;

import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import org.jspecify.annotations.Nullable;

/** Joins the JTA transaction on this thread. While it is active, Agroal gives out one connection, which is part of it. */
final class JtaTransactionBinding implements TransactionBinding {
    private final DataSource dataSource;
    private final TransactionSynchronizationRegistry registry;
    private final String name;

    JtaTransactionBinding(DataSource dataSource, TransactionSynchronizationRegistry registry, String name) {
        this.dataSource = dataSource;
        this.registry = registry;
        this.name = name;
    }

    @Override
    public Optional<ActiveTransaction> current() {
        int status = registry.getTransactionStatus();
        return status == Status.STATUS_ACTIVE || status == Status.STATUS_MARKED_ROLLBACK
            ? Optional.of(new Active()) : Optional.empty();
    }

    private final class Active implements ActiveTransaction {
        @Override
        public Optional<Connection> connection() {
            try {
                Connection connection = dataSource.getConnection();
                if (connection.getAutoCommit()) {
                    connection.close();
                    return Optional.empty();
                }
                return Optional.of(connection);
            } catch (SQLException e) {
                throw new VardeException("Could not join the transaction: " + e.getMessage(), e);
            }
        }

        /** What Varde says if the connection has no part in the transaction. */
        @Override
        public @Nullable String boundDataSourceDescription() {
            return "none, as the Quarkus data source " + name + " has jdbc.transactions=disabled";
        }

        @Override
        public void release(Connection connection) {
            try {
                connection.close();
            } catch (SQLException e) {
                throw new VardeException("Could not release the connection: " + e.getMessage(), e);
            }
        }

        @Override
        public void afterCommit(Runnable action) {
            afterCompletion(committed -> {
                if (committed) {
                    action.run();
                }
            });
        }

        @Override
        public void afterCompletion(Consumer<Boolean> action) {
            registry.registerInterposedSynchronization(new Synchronization() {
                @Override
                public void beforeCompletion() {}

                @Override
                public void afterCompletion(int status) {
                    action.accept(status == Status.STATUS_COMMITTED);
                }
            });
        }
    }
}
