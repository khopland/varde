package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.util.Objects;
import java.util.function.Consumer;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import org.hibernate.FlushMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/**
 * Optional JPA / Hibernate adapter for {@link Task#onCommit(CommitHook)} (requires
 * {@code jakarta.persistence-api} and Hibernate on the classpath).
 *
 * <p>Opens a short-lived Hibernate {@link Session} bound directly to Varde's atomic completion
 * connection, runs the callback, flushes pending SQL to Varde's connection, and closes the
 * persistence context without committing or closing the underlying connection.
 *
 * <p><strong>Guardrails:</strong>
 * <ul>
 *   <li>Do not call {@code em.getTransaction().begin()/commit()} — Varde owns the transaction.</li>
 *   <li>Do not rely on lazy loading of entities loaded outside {@code onCommit}; re-load by id,
 *       use {@code em.merge(...)}, or execute a JPQL {@code UPDATE}.</li>
 *   <li>For hot paths, prefer {@link VardeCommitHooks#jdbcClient} or {@link VardeJooqCommitHooks}.</li>
 * </ul>
 */
public final class VardeJpaCommitHooks {

    private VardeJpaCommitHooks() {}

    /**
     * Returns a {@link CommitHook} that runs {@code action} against a flush-only
     * {@link EntityManager} bound to Varde's atomic completion connection.
     */
    public static CommitHook entityManager(EntityManagerFactory emf, Consumer<EntityManager> action) {
        Objects.requireNonNull(emf, "emf");
        Objects.requireNonNull(action, "action");
        return conn -> runInSession(emf, conn, action);
    }

    private static void runInSession(EntityManagerFactory emf, Connection conn, Consumer<EntityManager> action) {
        SessionFactory sessionFactory;
        try {
            sessionFactory = emf.unwrap(SessionFactory.class);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                "VardeJpaCommitHooks requires a Hibernate-backed EntityManagerFactory", e);
        }
        try (Session session = sessionFactory.withOptions()
                .connection(CommitConnectionDataSource.nonClosing(conn))
                .flushMode(FlushMode.MANUAL)
                .openSession()) {
            action.accept(session);
            session.flush();
        }
    }
}
