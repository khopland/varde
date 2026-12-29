package io.github.khopland.varde;

import java.sql.Connection;
import java.util.Optional;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * Optional hook allowing {@code varde.push(...)} to join an active application transaction
 * (for example, Spring's {@code @Transactional}) and schedule post-commit wake-up actions.
 */
@FunctionalInterface
public interface TransactionBinding {

    TransactionBinding NONE = Optional::empty;

    Optional<ActiveTransaction> current();

    interface ActiveTransaction {
        /** The JDBC connection bound to the current transaction, if bound to Varde's DataSource. */
        Optional<Connection> connection();

        /**
         * Optional human-readable description of the {@link javax.sql.DataSource} bound to the current transaction,
         * used in diagnostics when {@link #connection()} is empty.
         */
        default @Nullable String boundDataSourceDescription() {
            return null;
        }

        /**
         * Releases a connection obtained from {@link #connection()} after Varde finishes using it
         * within the active transaction. Must not close a transaction-managed connection.
         */
        default void release(Connection connection) {}

        /** Registers an action to run only after the transaction commits. */
        void afterCommit(Runnable action);

        /**
         * Registers an action to run when the transaction completes, receiving {@code true} if the
         * transaction committed or {@code false} if it rolled back (or outcome is unknown).
         */
        default void afterCompletion(Consumer<Boolean> action) {
            afterCommit(() -> action.accept(true));
        }

        /**
         * Whether the transaction has gone back to a savepoint since the first action was registered. Then some of what Varde
         * wrote in it may be undone, although it commits.
         */
        default boolean rolledBackPartly() {
            return false;
        }
    }
}
