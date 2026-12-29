package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.TransactionBinding;

import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Joins active Spring {@code @Transactional} transactions on Varde's {@link DataSource}
 * (including wrapped or JPA-managed DataSources such as {@code LazyConnectionDataSourceProxy},
 * {@code DelegatingDataSource}, and {@code TransactionAwareDataSourceProxy}), properly releasing
 * {@link DataSourceUtils} connection references and firing wake-up notifications only after commit.
 *
 * <p>A push from an {@code afterCommit} callback commits by itself, since the transaction is over by then. To tell, the
 * binding must know of the transaction before it commits: see {@link #watch}.
 */
public final class SpringTransactionBinding implements TransactionBinding {

    private final DataSource dataSource;

    public SpringTransactionBinding(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Lets pushes from the {@code afterCommit} callbacks of this manager's transactions tell that those have committed. The
     * auto-configuration calls this for every transaction manager that is a Spring bean; call it for any other. Without it,
     * such a push is lost, unless something was pushed in the same transaction before it committed.
     */
    public static void watch(ConfigurableTransactionManager transactionManager) {
        transactionManager.addListener(new TransactionExecutionListener() {
            @Override
            public void afterBegin(TransactionExecution transaction, @Nullable Throwable failure) {
                if (failure == null && TransactionSynchronizationManager.isSynchronizationActive()) {
                    CommitMark.current();
                }
            }
        });
    }

    @Override
    public Optional<ActiveTransaction> current() {
        return TransactionSynchronizationManager.isSynchronizationActive()
            && TransactionSynchronizationManager.isActualTransactionActive() && CommitMark.current().join()
            ? Optional.of(new SpringActiveTransaction()) : Optional.empty();
    }

    private @Nullable AfterCommitActions findAfterCommitActions() {
        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            if (sync instanceof AfterCommitActions actions && actions.owner == this) {
                return actions;
            }
        }
        return null;
    }

    private AfterCommitActions getOrRegisterAfterCommitActions() {
        AfterCommitActions existing = findAfterCommitActions();
        if (existing != null) {
            return existing;
        }
        AfterCommitActions created = new AfterCommitActions(this);
        TransactionSynchronizationManager.registerSynchronization(created);
        return created;
    }

    private @Nullable DataSource resolveTransactionalDataSource() {
        List<DataSource> ownChain = unwrapChain(dataSource);
        for (DataSource candidate : ownChain) {
            if (hasConnectionHolder(candidate)) {
                return candidate;
            }
        }
        // Check resources bound to the current transaction for wrappers around the same underlying DataSource
        DataSource ownRoot = ownChain.getLast();
        for (Map.Entry<Object, Object> entry : TransactionSynchronizationManager.getResourceMap().entrySet()) {
            if (!(entry.getKey() instanceof DataSource boundDs) || !(entry.getValue() instanceof ConnectionHolder)) {
                continue;
            }
            if (sharesUnderlyingDataSource(boundDs, ownChain, ownRoot)) {
                return boundDs;
            }
        }
        return null;
    }

    private static boolean hasConnectionHolder(DataSource ds) {
        return TransactionSynchronizationManager.getResource(ds) instanceof ConnectionHolder;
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

    private static boolean sharesUnderlyingDataSource(
        DataSource boundDs,
        List<DataSource> ownChain,
        DataSource ownRoot
    ) {
        List<DataSource> boundChain = unwrapChain(boundDs);
        for (DataSource b : boundChain) {
            for (DataSource o : ownChain) {
                if (b.equals(o)) {
                    return true;
                }
            }
        }
        DataSource boundRoot = boundChain.getLast();
        return jdbcWraps(boundRoot, ownRoot) || jdbcWraps(ownRoot, boundRoot);
    }

    private static boolean jdbcWraps(DataSource wrapper, DataSource target) {
        if (wrapper.equals(target)) {
            return true;
        }
        try {
            Class<? extends DataSource> targetClass = target.getClass();
            if (wrapper.isWrapperFor(targetClass)) {
                DataSource unwrapped = wrapper.unwrap(targetClass);
                return target.equals(unwrapped);
            }
        } catch (SQLException | RuntimeException ignored) {
            // Not a wrapper for target
        }
        return false;
    }

    private final class SpringActiveTransaction implements ActiveTransaction {
        private @Nullable DataSource acquiredDataSource;
        private @Nullable AfterCommitActions actions;

        private AfterCommitActions actions() {
            if (actions == null) {
                actions = getOrRegisterAfterCommitActions();
            }
            return actions;
        }

        @Override
        public Optional<Connection> connection() {
            DataSource txDs = resolveTransactionalDataSource();
            if (txDs == null) {
                return Optional.empty();
            }
            Connection conn = DataSourceUtils.getConnection(txDs);
            if (!DataSourceUtils.isConnectionTransactional(conn, txDs)) {
                DataSourceUtils.releaseConnection(conn, txDs);
                return Optional.empty();
            }
            this.acquiredDataSource = txDs;
            return Optional.of(conn);
        }

        @Override
        public @Nullable String boundDataSourceDescription() {
            List<String> bound = new ArrayList<>();
            for (Map.Entry<Object, Object> entry : TransactionSynchronizationManager.getResourceMap().entrySet()) {
                if (entry.getKey() instanceof DataSource ds && entry.getValue() instanceof ConnectionHolder) {
                    bound.add(describeDataSource(ds));
                }
            }
            return bound.isEmpty() ? null : String.join(", ", bound);
        }

        private static String describeDataSource(DataSource ds) {
            String simple = ds.getClass().getSimpleName();
            try {
                Object poolName = ds.getClass().getMethod("getPoolName").invoke(ds);
                if (poolName != null) {
                    return simple + " (" + poolName + ")";
                }
            } catch (ReflectiveOperationException ignored) {
                // Not a HikariDataSource
            }
            return simple;
        }

        @Override
        public void release(Connection connection) {
            Objects.requireNonNull(connection, "connection");
            DataSource txDs = this.acquiredDataSource;
            this.acquiredDataSource = null;
            DataSourceUtils.releaseConnection(connection, txDs != null ? txDs : dataSource);
        }

        @Override
        public void afterCommit(Runnable action) {
            Objects.requireNonNull(action, "action");
            actions().addAfterCommit(action);
        }

        @Override
        public void afterCompletion(Consumer<Boolean> action) {
            Objects.requireNonNull(action, "action");
            actions().addAfterCompletion(action);
        }

        @Override
        public boolean rolledBackPartly() {
            return actions != null && actions.rolledBackPartly;
        }
    }

    private static final class AfterCommitActions implements TransactionSynchronization {
        private final SpringTransactionBinding owner;
        private final List<Runnable> actions = new ArrayList<>();
        private final List<Consumer<Boolean>> completionActions = new ArrayList<>();
        private boolean commitFinished;
        private boolean completionFinished;
        private boolean committedOutcome;
        private boolean rolledBackPartly;

        AfterCommitActions(SpringTransactionBinding owner) {
            this.owner = owner;
        }

        void addAfterCommit(Runnable action) {
            if (commitFinished) {
                action.run();
            } else {
                actions.add(action);
            }
        }

        void addAfterCompletion(Consumer<Boolean> action) {
            if (completionFinished) {
                action.accept(committedOutcome);
            } else {
                completionActions.add(action);
            }
        }

        @Override
        public void savepointRollback(Object savepoint) {
            rolledBackPartly = true;
        }

        @Override
        public void afterCommit() {
            RuntimeException failure = null;
            try {
                while (!actions.isEmpty()) {
                    List<Runnable> snapshot = List.copyOf(actions);
                    actions.clear();
                    for (Runnable action : snapshot) {
                        try {
                            action.run();
                        } catch (RuntimeException e) {
                            if (failure == null) {
                                failure = e;
                            } else {
                                failure.addSuppressed(e);
                            }
                        }
                    }
                }
            } finally {
                commitFinished = true;
            }
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public void afterCompletion(int status) {
            commitFinished = true;
            committedOutcome = status == STATUS_COMMITTED;
            actions.clear();
            RuntimeException failure = null;
            try {
                while (!completionActions.isEmpty()) {
                    List<Consumer<Boolean>> snapshot = List.copyOf(completionActions);
                    completionActions.clear();
                    for (Consumer<Boolean> action : snapshot) {
                        try {
                            action.accept(committedOutcome);
                        } catch (RuntimeException e) {
                            if (failure == null) {
                                failure = e;
                            } else {
                                failure.addSuppressed(e);
                            }
                        }
                    }
                }
            } finally {
                completionFinished = true;
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
