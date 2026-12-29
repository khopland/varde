package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.sql.DataSource;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;

import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.SimpleConnectionHandle;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

/**
 * Bridges Varde's atomic completion connection into Spring's {@link TransactionSynchronizationManager}
 * for the duration of a {@link Task#onCommit(CommitHook)} callback.
 *
 * <p>Auto-configured as a bean by {@link VardeAutoConfiguration}. Injected Spring {@code JdbcClient},
 * {@code JdbcTemplate}, and Spring Data JDBC repositories backed by Varde's {@link DataSource} will
 * execute on Varde's completion connection — acquiring zero extra pool connections — and commit or
 * roll back atomically with task completion.
 *
 * <p>JPA/Hibernate repositories cannot join this JDBC-only connection because they operate through an
 * {@code EntityManagerHolder} and would commit or roll back in a separate transaction. If a JPA
 * {@code EntityManagerHolder} is bound when {@link #bind(Runnable)} owns the transaction, this class
 * fails fast with an {@link IllegalStateException} so Varde rolls back the completion transaction
 * instead of committing a split-brain write. Call {@link Task#complete()} inside a {@code @Transactional}
 * method instead: that finishes the task in the transaction of JPA.
 */
public final class VardeCommitTransaction {

    private static final String JPA_ENTITY_MANAGER_HOLDER = "org.springframework.orm.jpa.EntityManagerHolder";

    private final DataSource dataSource;

    public VardeCommitTransaction(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Returns a {@link CommitHook} that binds Varde's completion connection to Spring's
     * transaction synchronization context while {@code action} runs.
     *
     * <p>If a Spring transaction is already active on the current thread (for example, when
     * {@link Task#saveCursor(String)} is called inside a {@code @Transactional} method), {@code action}
     * runs directly in that transaction without re-binding.
     *
     * <p>The callbacks of the transaction run as in any other, such as those of a {@code @TransactionalEventListener}. By the time
     * of {@code afterCommit}, the transaction is over, and what they write commits by itself. If a {@code @Transactional}
     * method that {@code action} calls marks the transaction for rollback, the attempt fails, even if {@code action}
     * goes on.
     */
    public CommitHook bind(Runnable action) {
        Objects.requireNonNull(action, "action");
        return conn -> runBound(conn, action);
    }

    private void runBound(Connection conn, Runnable action) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        Map<Object, Object> resourcesBefore = new HashMap<>(TransactionSynchronizationManager.getResourceMap());
        if (hasEntityManagerHolder(resourcesBefore)) {
            throw jpaEntityManagerInCommitHook();
        }
        Connection nonClosing = CommitConnectionDataSource.nonClosing(conn);
        ConnectionHolder holder = new ActiveConnectionHolder(nonClosing);
        holder.requested();

        List<DataSource> boundKeys = new ArrayList<>(4);
        boolean initializedSync = false;
        try {
            for (DataSource candidate : unwrapChain(dataSource)) {
                if (!TransactionSynchronizationManager.hasResource(candidate)) {
                    TransactionSynchronizationManager.bindResource(candidate, holder);
                    boundKeys.add(candidate);
                }
            }
            TransactionSynchronizationManager.setActualTransactionActive(true);
            if (!TransactionSynchronizationManager.isSynchronizationActive()) {
                TransactionSynchronizationManager.initSynchronization();
                initializedSync = true;
            }
            action.run();
            if (hasEntityManagerHolder(TransactionSynchronizationManager.getResourceMap())) {
                throw jpaEntityManagerInCommitHook();
            }
            if (initializedSync && !holder.isRollbackOnly()) {
                TransactionSynchronizationUtils.triggerBeforeCommit(false);
            }
            if (holder.isRollbackOnly()) {
                throw new UnexpectedRollbackException("Transaction rolled back because it has been marked as rollback-only");
            }
        } finally {
            if (initializedSync) {
                TransactionSynchronizationUtils.triggerBeforeCompletion();
                List<TransactionSynchronization> callbacks = TransactionSynchronizationManager.getSynchronizations();
                TransactionSynchronizationManager.clearSynchronization();
                if (!TopicScope.afterCompletion(committed -> completed(callbacks, committed))) {
                    // Varde doesn't run this hook, so nobody tells how it ended
                    TransactionSynchronizationUtils.invokeAfterCompletion(callbacks, TransactionSynchronization.STATUS_UNKNOWN);
                }
            }
            TransactionSynchronizationManager.setActualTransactionActive(false);
            for (DataSource key : boundKeys) {
                TransactionSynchronizationManager.unbindResourceIfPossible(key);
            }
        }
    }

    private static boolean hasEntityManagerHolder(Map<Object, Object> resources) {
        for (Object value : resources.values()) {
            if (isEntityManagerHolder(value)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isEntityManagerHolder(@Nullable Object resource) {
        if (resource == null) {
            return false;
        }
        @Nullable Class<?> type = resource.getClass();
        while (type != null) {
            if (JPA_ENTITY_MANAGER_HOLDER.equals(type.getName())) {
                return true;
            }
            type = type.getSuperclass();
        }
        return false;
    }

    private static IllegalStateException jpaEntityManagerInCommitHook() {
        return new IllegalStateException(
            "A JPA/Hibernate EntityManager (EntityManagerHolder) was bound inside VardeCommitTransaction.bind(...). "
                + "JPA/Hibernate cannot join Varde's JDBC completion connection and would commit or roll back in a "
                + "separate transaction, breaking atomic task completion. Use JdbcClient, JdbcTemplate, or Spring Data "
                + "JDBC inside task.onCommit(...), or call a @Transactional JPA service method directly in the handler, "
                + "with task.complete() as its last line. "
                + "See docs/tasks.md#spring-data-jpa-and-hibernate.");
    }

    private static void completed(List<TransactionSynchronization> callbacks, boolean committed) {
        try {
            if (committed) {
                TransactionSynchronizationUtils.invokeAfterCommit(callbacks);
            }
        } finally {
            TransactionSynchronizationUtils.invokeAfterCompletion(callbacks,
                committed ? TransactionSynchronization.STATUS_COMMITTED : TransactionSynchronization.STATUS_ROLLED_BACK);
        }
    }

    private static List<DataSource> unwrapChain(DataSource ds) {
        List<DataSource> chain = new ArrayList<>(4);
        DataSource current = ds;
        while (current != null && !containsIdentity(chain, current)) {
            chain.add(current);
            if (current instanceof DelegatingDataSource delegating) {
                current = delegating.getTargetDataSource();
            } else {
                current = null;
            }
        }
        return chain;
    }

    @SuppressWarnings("ReferenceEquality") // Cycle protection by object identity
    private static boolean containsIdentity(List<DataSource> list, DataSource target) {
        for (DataSource item : list) {
            if (item == target) {
                return true;
            }
        }
        return false;
    }

    private static final class ActiveConnectionHolder extends ConnectionHolder {
        ActiveConnectionHolder(Connection connection) {
            super(new SimpleConnectionHandle(connection));
            setTransactionActive(true);
        }
    }
}
