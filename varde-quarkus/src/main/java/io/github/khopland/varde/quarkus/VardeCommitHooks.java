package io.github.khopland.varde.quarkus;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.function.Consumer;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.quarkus.runtime.NonClosing;

import io.quarkus.narayana.jta.QuarkusTransaction;
import jakarta.persistence.EntityManager;
import org.hibernate.FlushMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.postgresql.PGConnection;

/**
 * Hibernate ORM in {@link Task#onCommit(CommitHook)}: what it writes commits together with the task, on Varde's connection, so
 * none is held while the handler runs.
 *
 * {@snippet :
 * task.onCommit(VardeCommitHooks.entityManager(sessionFactory, em -> em.persist(new Receipt(charge))));
 * }
 *
 * <p>Varde may run a hook again after a failure of the database, so it must do nothing but that.
 */
@Experimental
public final class VardeCommitHooks {
    private VardeCommitHooks() {}

    /**
     * Runs {@code action} with an {@link EntityManager} on Varde's connection, and writes what is new or changed when it is
     * done. Don't begin or commit a transaction in it, and load entities again that you have from before.
     */
    public static CommitHook entityManager(SessionFactory factory, Consumer<EntityManager> action) {
        Objects.requireNonNull(factory, "factory");
        Objects.requireNonNull(action, "action");
        return connection -> run(factory, connection, action);
    }

    private static void run(SessionFactory factory, Connection connection, Consumer<EntityManager> action) throws SQLException {
        // Hibernate writes only in a JTA transaction. This one is empty, and what is written commits with Varde's own. Agroal
        // refuses a connection in a transaction that it wasn't taken in, so Hibernate gets the one below Agroal's.
        Connection own = NonClosing.of((Connection) connection.unwrap(PGConnection.class));
        QuarkusTransaction.requiringNew().run(() -> {
            try (Session session = factory.withOptions().connection(own).flushMode(FlushMode.MANUAL)
                    .openSession()) {
                action.accept(session);
                session.flush();
            }
        });
    }
}
