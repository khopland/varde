package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for {@link SpringTransactionBinding}: ConnectionHolder reference-count release,
 * wrapped DataSources ({@link LazyConnectionDataSourceProxy}, {@link DelegatingDataSource},
 * {@link TransactionAwareDataSourceProxy}), fail-fast on unrelated DataSources, push inside
 * {@code afterCommit} (no CME and commits on a fresh tx), and rollback Observation error marking.
 */
class SpringTransactionBindingRegressionTest {

    @VardeName("tx.demo")
    static final class TxDemoTopic implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @Test
    void releasesConnectionHolderReferenceCountAfterPushAndCancelPending() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            DataSourceTransactionManager txManager = new DataSourceTransactionManager(ds);
            TransactionTemplate tx = new TransactionTemplate(txManager);

            try (Varde varde = Varde.builder(ds)
                .migrateSchema(false)
                .processingEnabled(false)
                .transactionBinding(new SpringTransactionBinding(ds))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                tx.executeWithoutResult(_ -> {
                    ConnectionHolder holder = (ConnectionHolder) TransactionSynchronizationManager.getResource(ds);
                    assertThat(holder).isNotNull();
                    assertThat(holder.isOpen()).isFalse();

                    varde.push(TaskDraft.of(TxDemoTopic.class, "k1", "v1"));
                    // ConnectionHolder referenceCount must be back to 0 (isOpen() == false) after push returns
                    assertThat(holder.isOpen()).isFalse();

                    varde.cancelPending(TxDemoTopic.class, "k1");
                    assertThat(holder.isOpen()).isFalse();
                });
            }
        }
    }

    @Test
    void joinsTransactionsAcrossWrappedDataSourcesAndFailsFastOnUnrelatedDataSource() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             EmbeddedVardePostgres.TestDatabase otherDb = EmbeddedVardePostgres.createDatabase()) {
            DataSource rawDs = db.dataSource();
            DataSource lazyDs = new LazyConnectionDataSourceProxy(rawDs);
            DataSource txAwareDs = new TransactionAwareDataSourceProxy(rawDs);
            DataSource delegatingDs = new DelegatingDataSource(lazyDs);

            // Case 1: TransactionManager on LazyConnectionDataSourceProxy, Varde on raw DataSource
            DataSourceTransactionManager lazyTxManager = new DataSourceTransactionManager(lazyDs);
            TransactionTemplate lazyTx = new TransactionTemplate(lazyTxManager);
            try (Varde varde = Varde.builder(rawDs)
                .migrateSchema(false)
                .processingEnabled(false)
                .transactionBinding(new SpringTransactionBinding(rawDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                // Rollback must discard the task (proving it truly joined the LazyConnectionDataSourceProxy tx)
                lazyTx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TxDemoTopic.class, "lazy-rb", "v"));
                    status.setRollbackOnly();
                });
                assertThat(varde.admin().stats("tx.demo").ready()).isZero();

                // Commit must persist the task
                lazyTx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TxDemoTopic.class, "lazy-ok", "v")));
                assertThat(varde.admin().stats("tx.demo").ready()).isEqualTo(1L);
            }

            // Case 2: TransactionManager on raw DataSource, Varde on DelegatingDataSource(LazyConnectionDataSourceProxy(rawDs))
            DataSourceTransactionManager rawTxManager = new DataSourceTransactionManager(rawDs);
            TransactionTemplate rawTx = new TransactionTemplate(rawTxManager);
            try (Varde varde = Varde.builder(delegatingDs)
                .migrateSchema(false)
                .processingEnabled(false)
                .transactionBinding(new SpringTransactionBinding(delegatingDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                rawTx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TxDemoTopic.class, "del-rb", "v"));
                    status.setRollbackOnly();
                });
                assertThat(varde.admin().stats("tx.demo").ready()).isEqualTo(1L);

                rawTx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TxDemoTopic.class, "del-ok", "v")));
                assertThat(varde.admin().stats("tx.demo").ready()).isEqualTo(2L);
            }

            // Case 3: TransactionManager on TransactionAwareDataSourceProxy, Varde on raw DataSource
            TransactionTemplate txAwareTx = new TransactionTemplate(new DataSourceTransactionManager(txAwareDs));
            try (Varde varde = Varde.builder(rawDs)
                .migrateSchema(false)
                .processingEnabled(false)
                .transactionBinding(new SpringTransactionBinding(rawDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                txAwareTx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TxDemoTopic.class, "txa-ok", "v")));
                assertThat(varde.admin().stats("tx.demo").ready()).isEqualTo(3L);
            }

            // Case 4: Active transaction on an unrelated DataSource must still fail fast
            TransactionTemplate unrelatedTx = new TransactionTemplate(new DataSourceTransactionManager(otherDb.dataSource()));
            try (Varde varde = Varde.builder(rawDs)
                .migrateSchema(false)
                .processingEnabled(false)
                .transactionBinding(new SpringTransactionBinding(rawDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                assertThatThrownBy(() -> unrelatedTx.executeWithoutResult(_ ->
                    varde.push(TaskDraft.of(TxDemoTopic.class, "wrong-ds", "v"))))
                    .isInstanceOf(VardeException.class)
                    .hasMessageContaining("not bound to Varde's DataSource");
            }
        }
    }

    @Test
    void pushTriggeredInsideAfterCommitAvoidsCmeAndCommitsOnFreshTransaction() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
            SpringTransactionBinding binding = new SpringTransactionBinding(ds);
            AtomicReference<Varde> vardeRef = new AtomicReference<>();
            AtomicBoolean followUpPushed = new AtomicBoolean();

            VardeObserver pushFromAfterCommitObserver = new VardeObserver() {
                @Override
                public void onPush(String topic, PushResult.Status status) {
                    // Nothing here
                }
            };

            try (Varde varde = Varde.builder(ds)
                .migrateSchema(false)
                .processingEnabled(false)
                .observer(pushFromAfterCommitObserver)
                .transactionBinding(binding)
                .handler(new TxDemoTopic())
                .build()) {
                vardeRef.set(varde);
                varde.start();

                tx.executeWithoutResult(_ -> {
                    varde.push(TaskDraft.of(TxDemoTopic.class, "first", "v1"));
                    // Register an afterCommit action on the same SpringTransactionBinding that triggers another push
                    binding.current().orElseThrow().afterCommit(() -> {
                        if (followUpPushed.compareAndSet(false, true)) {
                            vardeRef.get().push(TaskDraft.of(TxDemoTopic.class, "from-after-commit", "v2"));
                        }
                    });
                });

                assertThat(followUpPushed).isTrue();
                // Both tasks MUST be persisted (the second ran on a fresh transaction, not the already-committed one)
                assertThat(varde.admin().stats("tx.demo").ready()).isEqualTo(2L);
            }
        }
    }

    @Test
    void observationPushSpanMarksErrorWhenSpringTransactionRollsBack() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds));

            ObservationRegistry obsRegistry = ObservationRegistry.create();
            List<Observation.Context> stopped = new CopyOnWriteArrayList<>();
            obsRegistry.observationConfig().observationHandler(new ObservationHandler<>() {
                @Override
                public boolean supportsContext(Observation.Context context) {
                    return context instanceof ObservationVardeObserver.PushContext;
                }

                @Override
                public void onStop(Observation.Context context) {
                    stopped.add(context);
                }
            });

            try (Varde varde = Varde.builder(ds)
                .migrateSchema(false)
                .processingEnabled(false)
                .heartbeatInterval(Duration.ofMillis(200))
                .nodeLease(Duration.ofSeconds(2))
                .observer(new ObservationVardeObserver(obsRegistry))
                .transactionBinding(new SpringTransactionBinding(ds))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                tx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TxDemoTopic.class, "rb-obs", "v"));
                    // Span must NOT have stopped before transaction finishes
                    assertThat(stopped).isEmpty();
                    status.setRollbackOnly();
                });

                assertThat(stopped).hasSize(1);
                assertThat(stopped.getFirst().getError()).isNotNull();

                tx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TxDemoTopic.class, "ok-obs", "v")));
                assertThat(stopped).hasSize(2);
                assertThat(stopped.get(1).getError()).isNull();
            }
        }
    }
}
