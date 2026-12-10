package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

import io.github.khopland.varde.TransactionBinding;

import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Joins active Spring {@code @Transactional} transactions on Varde's {@link DataSource}
 * and fires wake-up notifications only after the transaction commits.
 */
public final class SpringTransactionBinding implements TransactionBinding {

    private final DataSource dataSource;

    public SpringTransactionBinding(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<ActiveTransaction> current() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()
            || !TransactionSynchronizationManager.isActualTransactionActive()) {
            return Optional.empty();
        }
        return Optional.of(new ActiveTransaction() {
            @Override
            public Optional<Connection> connection() {
                if (!TransactionSynchronizationManager.hasResource(dataSource)) {
                    return Optional.empty();
                }
                return Optional.of(DataSourceUtils.getConnection(dataSource));
            }

            @Override
            public void afterCommit(Runnable action) {
                for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                    if (sync instanceof AfterCommitActions actions && actions.owner == SpringTransactionBinding.this) {
                        actions.actions.add(action);
                        return;
                    }
                }
                AfterCommitActions actions = new AfterCommitActions(SpringTransactionBinding.this);
                actions.actions.add(action);
                TransactionSynchronizationManager.registerSynchronization(actions);
            }
        });
    }

    private static final class AfterCommitActions implements TransactionSynchronization {
        private final SpringTransactionBinding owner;
        private final List<Runnable> actions = new ArrayList<>();

        AfterCommitActions(SpringTransactionBinding owner) {
            this.owner = owner;
        }

        @Override
        public void afterCommit() {
            RuntimeException failure = null;
            for (Runnable action : actions) {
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
            if (failure != null) {
                throw failure;
            }
        }
    }
}
