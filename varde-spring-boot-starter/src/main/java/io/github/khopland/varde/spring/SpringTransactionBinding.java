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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 *
 * <p>In a transaction of another manager that runs inside one on Varde's {@link DataSource}, all still belongs to the outer one,
 * and waits for its end.
 */
public final class SpringTransactionBinding implements TransactionBinding {

    private static final Logger log = LoggerFactory.getLogger(SpringTransactionBinding.class);

    private final DataSource dataSource;

    public SpringTransactionBinding(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Lets pushes from the {@code afterCommit} callbacks of this manager's transactions tell that those have committed. The
     * auto-configuration calls this for every transaction manager that is a Spring bean; call it for any other. Without it,
     * such a push is lost, unless something was pushed in the same transaction before it committed. And what a task saves while
     * a transaction of another manager runs inside one of this manager may count as saved although this one rolls back.
     */
    public static void watch(ConfigurableTransactionManager transactionManager) {
        transactionManager.addListener(new TransactionExecutionListener() {
            @Override
            public void afterBegin(TransactionExecution transaction, @Nullable Throwable failure) {
                if (failure == null && TransactionSynchronizationManager.isSynchronizationActive()) {
                    CommitMark.current().ownConnections();
                }
            }
        });
    }

    @Override
    public Optional<ActiveTransaction> current() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()
                || !TransactionSynchronizationManager.isActualTransactionActive()) {
            return Optional.empty();
        }
        DataSource bound = resolveTransactionalDataSource();
        CommitMark transaction = bound != null && TransactionSynchronizationManager.getResource(bound) instanceof ConnectionHolder own
            ? CommitMark.of(own) : CommitMark.current();
        return transaction.join() ? Optional.of(new SpringActiveTransaction(transaction)) : Optional.empty();
    }

    private AfterCommitActions afterCommitActions(CommitMark transaction) {
        for (TransactionSynchronization callback : transaction.callbacks()) {
            if (callback instanceof AfterCommitActions actions && actions.owner == this) {
                return actions;
            }
        }
        AfterCommitActions created = new AfterCommitActions(this);
        transaction.register(created);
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
        private final CommitMark transaction;
        private @Nullable DataSource acquiredDataSource;
        private @Nullable AfterCommitActions actions;

        SpringActiveTransaction(CommitMark transaction) {
            this.transaction = transaction;
        }

        private AfterCommitActions actions() {
            if (actions == null) {
                actions = afterCommitActions(transaction);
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
        public boolean isOutcomeUnknown() {
            return actions != null && actions.outcomeUnknown;
        }
    }

    private static final class AfterCommitActions implements TransactionSynchronization {
        private final SpringTransactionBinding owner;
        private final List<Runnable> actions = new ArrayList<>();
        private final List<Consumer<Boolean>> completionActions = new ArrayList<>();
        /** Since the first action, in order. Spring doesn't tell when one is released, and never goes back to it then. */
        private final List<Mark> savepoints = new ArrayList<>(0);
        private boolean commitFinished;
        private boolean completionFinished;
        private boolean committedOutcome;
        private boolean outcomeUnknown;

        /** How many actions there were when a savepoint was made. */
        private record Mark(Object savepoint, int actions, int completionActions) {}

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
        public void savepoint(Object savepoint) {
            savepoints.add(new Mark(savepoint, actions.size(), completionActions.size()));
        }

        /** Undoes what came after the savepoint. One that is not known here was made before the first action. */
        @Override
        @SuppressWarnings("ReferenceEquality") // a savepoint is itself only
        public void savepointRollback(Object savepoint) {
            int known = savepoints.size() - 1;
            while (known >= 0 && savepoints.get(known).savepoint != savepoint) {
                known--;
            }
            Mark mark = known < 0 ? new Mark(savepoint, 0, 0) : savepoints.get(known);
            savepoints.subList(known + 1, savepoints.size()).clear();
            actions.subList(mark.actions, actions.size()).clear();
            List<Consumer<Boolean>> undone = completionActions.subList(mark.completionActions, completionActions.size());
            List<Consumer<Boolean>> lastFirst = List.copyOf(undone).reversed();
            undone.clear();
            for (Consumer<Boolean> action : lastFirst) {
                try {
                    action.accept(false);
                } catch (RuntimeException e) {
                    log.warn("An action after a rollback to a savepoint failed", e); // Spring has yet to roll back
                }
            }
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
            outcomeUnknown = status == STATUS_UNKNOWN;
            actions.clear();
            RuntimeException failure = null;
            try {
                while (!completionActions.isEmpty()) {
                    List<Consumer<Boolean>> snapshot = List.copyOf(completionActions);
                    completionActions.clear();
                    for (Consumer<Boolean> action : committedOutcome ? snapshot : snapshot.reversed()) {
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
