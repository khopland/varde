package io.github.khopland.varde;

import java.sql.Connection;
import java.util.Optional;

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

        /** Registers an action to run only after the transaction commits. */
        void afterCommit(Runnable action);
    }
}
