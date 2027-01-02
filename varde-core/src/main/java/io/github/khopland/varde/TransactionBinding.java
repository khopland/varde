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

        /** Registers an action to run only after the transaction commits, unless it goes back to an earlier savepoint. */
        void afterCommit(Runnable action);

        /**
         * Registers an action to run when the transaction completes, receiving {@code true} if the
         * transaction committed or {@code false} if it rolled back (or outcome is unknown).
         *
         * <p>An action whose part of the transaction is undone, since that goes back to a savepoint from before the action was
         * registered, gets {@code false} then and there, and is done with. What Varde wrote in that part is gone although the
         * transaction commits, and it would otherwise take the write for saved: a follow-up task would be lost. Actions that get
         * {@code false} run in reverse order, the last one first.
         */
        default void afterCompletion(Consumer<Boolean> action) {
            afterCommit(() -> action.accept(true));
        }

        /**
         * Whether the transaction ended without an answer from the database, so that it may have committed. Varde asks this in
         * an action of {@link #afterCompletion} that got {@code false}. What a task had saved there is then not written again in
         * the same attempt, since it could be done twice.
         */
        default boolean isOutcomeUnknown() {
            return false;
        }
    }
}
