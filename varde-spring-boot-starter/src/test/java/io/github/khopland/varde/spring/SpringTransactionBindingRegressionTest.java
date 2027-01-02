package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.jdbc.PgConnection;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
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

    static final TopicRef<String> TX_DEMO_TOPIC_TOPIC = TopicRef.of("tx.demo", String.class);
    static final class TxDemoTopic implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return TX_DEMO_TOPIC_TOPIC; }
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
                .producerOnly()
                .transactionBinding(new SpringTransactionBinding(ds))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                tx.executeWithoutResult(_ -> {
                    ConnectionHolder holder = (ConnectionHolder) TransactionSynchronizationManager.getResource(ds);
                    assertThat(holder).isNotNull();
                    assertThat(holder.isOpen()).isFalse();

                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "k1", "v1"));
                    // ConnectionHolder referenceCount must be back to 0 (isOpen() == false) after push returns
                    assertThat(holder.isOpen()).isFalse();

                    varde.cancelPending(TX_DEMO_TOPIC_TOPIC, "k1");
                    assertThat(holder.isOpen()).isFalse();
                });
            }
        }
    }

    static final TopicRef<String> LONG_TOPIC = TopicRef.of("tx.long", String.class);

    @Test
    void aSavedCursorIsPartOfTheHandlersTransaction() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            JdbcTemplate jdbc = new JdbcTemplate(ds);
            jdbc.execute("CREATE TABLE chunk (n int NOT NULL, how text NOT NULL)");
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
            CompletableFuture<List<@Nullable String>> saved = new CompletableFuture<>();
            try (Varde varde = Varde.builder(ds).migrateSchema(false).transactionBinding(new SpringTransactionBinding(ds))
                .topic(LONG_TOPIC, task -> {
                    List<@Nullable String> cursors = new ArrayList<>();
                    String select = "SELECT system_meta ->> 'cursor' FROM varde.run_queue WHERE task_id = " + task.id();
                    try {
                        task.onCommit(conn -> {
                            try (Statement st = conn.createStatement()) {
                                st.execute("INSERT INTO chunk VALUES (1, 'hook')");
                            }
                        });
                        tx.executeWithoutResult(status -> {
                            jdbc.update("INSERT INTO chunk VALUES (1, 'handler')");
                            task.saveCursor("1");
                            status.setRollbackOnly();
                        });
                        cursors.add(jdbc.queryForObject(select, String.class));
                        tx.executeWithoutResult(_ -> {
                            jdbc.update("INSERT INTO chunk VALUES (2, 'handler')");
                            task.saveCursor("2");
                        });
                        cursors.add(jdbc.queryForObject(select, String.class));
                        saved.complete(cursors);
                    } catch (Throwable t) {
                        saved.completeExceptionally(t);
                    }
                    return Decision.success();
                }).build()) {
                varde.start();
                varde.push(TaskDraft.of(LONG_TOPIC, "k", "v"));
                assertThat(saved.get(20, TimeUnit.SECONDS)).containsExactly(null, "2");
            }
            // The hook waited for the transaction that committed, and did not run again when the task succeeded
            assertThat(jdbc.queryForList("SELECT n || how FROM chunk ORDER BY 1", String.class)).containsExactly("1hook", "2handler");
        }
    }

    /** The connection breaks as the handler's transaction commits, so Spring doesn't know how it ended, and the handler goes on. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void whatMayHaveCommittedWithTheHandlersTransactionIsNotWrittenAgain(boolean jdbcManager) throws Exception {
        AtomicBoolean breaks = new AtomicBoolean();
        CountDownLatch completed = new CountDownLatch(1);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            JdbcTemplate jdbc = new JdbcTemplate(db.dataSource());
            jdbc.execute("CREATE TABLE chunk (n int NOT NULL)");
            DataSource ds = losesAnswers(db.dataSource(), breaks);
            TransactionTemplate tx = new TransactionTemplate(
                jdbcManager ? new JdbcTransactionManager(ds) : new DataSourceTransactionManager(ds));
            List<@Nullable String> cursors = new CopyOnWriteArrayList<>();
            try (Varde varde = Varde.builder(ds).migrateSchema(false).transactionBinding(new SpringTransactionBinding(ds))
                .observer(new VardeObserver() {
                    @Override
                    public void onEvent(TaskEvent event) {
                        if (event instanceof TaskEvent.Completed) {
                            completed.countDown();
                        }
                    }
                })
                .topic(LONG_TOPIC, o -> o.retryPolicy(RetryPolicy.standard().withBackoff(Duration.ofMillis(10), Duration.ofMillis(10))), task -> {
                    cursors.add(String.valueOf(task.cursor()));
                    if (task.cursor() != null) {
                        return Decision.success();
                    }
                    task.onCommit(conn -> {
                        try (Statement st = conn.createStatement()) {
                            st.execute("INSERT INTO chunk VALUES (1)");
                        }
                    });
                    assertThatThrownBy(() -> tx.executeWithoutResult(_ -> {
                        task.saveCursor("1");
                        breaks.set(true);
                    })).isInstanceOf(RuntimeException.class);
                    return Decision.success();
                }).build()) {
                varde.start();
                varde.push(TaskDraft.of(LONG_TOPIC, "k", "v"));
                assertThat(completed.await(20, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(jdbc.queryForObject("SELECT count(*) FROM chunk", Integer.class)).isEqualTo(1);
            assertThat(cursors).containsExactly("null", "1");
        }
    }

    /** Connections that break right after Postgres has committed, if {@code breaks} is set. */
    private static DataSource losesAnswers(DataSource ds, AtomicBoolean breaks) {
        return new DelegatingDataSource(ds) {
            @Override
            public Connection getConnection() throws SQLException {
                Connection conn = super.getConnection();
                return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
                    (_, method, args) -> {
                        try {
                            Object result = method.invoke(conn, args);
                            if (method.getName().equals("commit") && breaks.compareAndSet(true, false)) {
                                conn.unwrap(PgConnection.class).close();
                                throw new SQLException("the answer got lost", "08006");
                            }
                            return result;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
            }
        };
    }

    static final TopicRef<String> ONCE_TOPIC = TopicRef.of("tx.once", String.class);

    @Test
    void theResultOfAStepIsForgottenWhenTheHandlersTransactionRollsBack() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
            CompletableFuture<List<String>> ran = new CompletableFuture<>();
            try (Varde varde = Varde.builder(ds).migrateSchema(false).transactionBinding(new SpringTransactionBinding(ds))
                .topic(ONCE_TOPIC, task -> {
                    List<String> results = new ArrayList<>();
                    try {
                        for (String result : List.of("rolled back", "first", "second")) {
                            tx.executeWithoutResult(status -> {
                                results.add(task.once("charge", String.class, () -> result));
                                if (result.equals("rolled back")) {
                                    status.setRollbackOnly();
                                }
                            });
                        }
                        ran.complete(results);
                    } catch (Throwable t) {
                        ran.completeExceptionally(t);
                    }
                    return Decision.success();
                }).build()) {
                varde.start();
                varde.push(TaskDraft.of(ONCE_TOPIC, "k", "v"));
                assertThat(ran.get(20, TimeUnit.SECONDS)).containsExactly("rolled back", "first", "first");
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
                .producerOnly()
                .transactionBinding(new SpringTransactionBinding(rawDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                // Rollback must discard the task (proving it truly joined the LazyConnectionDataSourceProxy tx)
                lazyTx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "lazy-rb", "v"));
                    status.setRollbackOnly();
                });
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isZero();

                // Commit must persist the task
                lazyTx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "lazy-ok", "v")));
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(1L);
            }

            // Case 2: TransactionManager on raw DataSource, Varde on DelegatingDataSource(LazyConnectionDataSourceProxy(rawDs))
            DataSourceTransactionManager rawTxManager = new DataSourceTransactionManager(rawDs);
            TransactionTemplate rawTx = new TransactionTemplate(rawTxManager);
            try (Varde varde = Varde.builder(delegatingDs)
                .migrateSchema(false)
                .producerOnly()
                .transactionBinding(new SpringTransactionBinding(delegatingDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                rawTx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "del-rb", "v"));
                    status.setRollbackOnly();
                });
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(1L);

                rawTx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "del-ok", "v")));
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(2L);
            }

            // Case 3: TransactionManager on TransactionAwareDataSourceProxy, Varde on raw DataSource
            TransactionTemplate txAwareTx = new TransactionTemplate(new DataSourceTransactionManager(txAwareDs));
            try (Varde varde = Varde.builder(rawDs)
                .migrateSchema(false)
                .producerOnly()
                .transactionBinding(new SpringTransactionBinding(rawDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                txAwareTx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "txa-ok", "v")));
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(3L);
            }

            // Case 4: Active transaction on an unrelated DataSource must still fail fast
            TransactionTemplate unrelatedTx = new TransactionTemplate(new DataSourceTransactionManager(otherDb.dataSource()));
            try (Varde varde = Varde.builder(rawDs)
                .migrateSchema(false)
                .producerOnly()
                .transactionBinding(new SpringTransactionBinding(rawDs))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                assertThatThrownBy(() -> unrelatedTx.executeWithoutResult(_ ->
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "wrong-ds", "v"))))
                    .isInstanceOf(VardeException.class)
                    .hasMessageContaining("VRD-E501")
                    .hasMessageContaining("different DataSource than Varde");
            }
        }
    }

    /** What libraries that log or count queries put around a DataSource: a wrapper as JDBC knows it, but Spring doesn't. */
    private static final class QueryCounting extends AbstractDataSource {
        private final DataSource target;

        QueryCounting(DataSource target) {
            this.target = target;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return target.getConnection();
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return target.getConnection(username, password);
        }

        @Override
        public <T> T unwrap(Class<T> type) throws SQLException {
            return type.isInstance(target) ? type.cast(target) : super.unwrap(type);
        }

        @Override
        public boolean isWrapperFor(Class<?> type) throws SQLException {
            return type.isInstance(target) || super.isWrapperFor(type);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void joinsATransactionOfADataSourceThatOnlyJdbcKnowsAsAWrapper(boolean vardeHasTheWrapper) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource wrapper = new QueryCounting(db.dataSource());
            DataSource vardes = vardeHasTheWrapper ? wrapper : db.dataSource();
            TransactionTemplate tx = new TransactionTemplate(
                new DataSourceTransactionManager(vardeHasTheWrapper ? db.dataSource() : wrapper));
            try (Varde varde = Varde.builder(vardes).migrateSchema(false).producerOnly()
                .transactionBinding(new SpringTransactionBinding(vardes)).handler(new TxDemoTopic()).build()) {
                varde.start();
                tx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "rolled-back", "v"));
                    status.setRollbackOnly();
                });
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isZero();
                tx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "committed", "v")));
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(1L);
            }
        }
    }

    @Test
    void anActionThatFailsAfterTheCommitDoesNotStopTheOthers() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(db.dataSource()));
            SpringTransactionBinding binding = new SpringTransactionBinding(db.dataSource());
            List<String> ran = new CopyOnWriteArrayList<>();

            assertThatThrownBy(() -> tx.executeWithoutResult(_ -> {
                TransactionBinding.ActiveTransaction transaction = binding.current().orElseThrow();
                transaction.afterCommit(() -> {
                    throw new IllegalStateException("first");
                });
                transaction.afterCommit(() -> ran.add("commit"));
                transaction.afterCommit(() -> {
                    throw new IllegalStateException("second");
                });
                transaction.afterCompletion(_ -> {
                    throw new IllegalStateException("third");
                });
                transaction.afterCompletion(committed -> ran.add("completion, committed: " + committed));
                transaction.afterCompletion(_ -> {
                    throw new IllegalStateException("fourth");
                });
            })).hasMessage("first").satisfies(failure ->
                assertThat(failure.getSuppressed()).extracting(Throwable::getMessage).containsExactly("second"));
            assertThat(ran).containsExactly("commit", "completion, committed: true");
        }
    }

    /** Actions hear at once that their part is undone, the last one first, and nothing more at the end. */
    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void goingBackToASavepointUndoesTheActionsThatCameAfterIt(CapturedOutput output) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(db.dataSource()));
            SpringTransactionBinding binding = new SpringTransactionBinding(db.dataSource());
            List<String> ran = new ArrayList<>();
            Consumer<String> act = name -> {
                TransactionBinding.ActiveTransaction transaction = binding.current().orElseThrow();
                transaction.afterCommit(() -> ran.add(name + " visible"));
                transaction.afterCompletion(committed -> ran.add(name + " " + committed));
            };

            tx.executeWithoutResult(status -> {
                Object unknown = status.createSavepoint(); // nothing was registered yet
                act.accept("a");
                status.rollbackToSavepoint(unknown);
                assertThat(ran).containsExactly("a false");
                ran.clear();

                act.accept("b");
                Object outer = status.createSavepoint();
                act.accept("c");
                Object released = status.createSavepoint();
                act.accept("d");
                status.releaseSavepoint(released);
                binding.current().orElseThrow().afterCompletion(_ -> {
                    throw new IllegalStateException("must not keep Spring from rolling back");
                });
                status.createSavepoint();
                act.accept("e");
                status.rollbackToSavepoint(outer);
                assertThat(ran).containsExactly("e false", "d false", "c false");
                ran.clear();

                act.accept("f");
                status.rollbackToSavepoint(outer);
                assertThat(ran).as("the savepoint is still there").containsExactly("f false");
                ran.clear();
                act.accept("g");
            });
            assertThat(ran).containsExactly("b visible", "g visible", "b true", "g true");
            assertThat(output).contains("must not keep Spring from rolling back");
        }
    }

    /** A push that a nested transaction took back wakes nobody, and its observers hear that it failed. */
    @Test
    void aPushThatASavepointUndidIsNotAnnounced() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSourceTransactionManager manager = new DataSourceTransactionManager(db.dataSource());
            TransactionTemplate tx = new TransactionTemplate(manager);
            TransactionTemplate nested = new TransactionTemplate(manager);
            nested.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
            List<String> heard = new ArrayList<>();
            try (Varde varde = Varde.builder(db.dataSource()).transactionBinding(new SpringTransactionBinding(db.dataSource()))
                    .observer(new VardeObserver() {
                        @Override
                        public void onEvent(TaskEvent event) {
                            if (event instanceof TaskEvent.Pushed pushed) {
                                heard.add("pushed " + pushed.identifier());
                            }
                        }

                        @Override
                        public PushScope openPushScope(String topic) {
                            return new PushScope() {
                                @Override
                                public Map<String, String> systemMeta() {
                                    return Map.of();
                                }

                                @Override
                                public void onError(Throwable error) {
                                    heard.add(String.valueOf(error.getMessage()));
                                }

                                @Override
                                public void close() {
                                    heard.add("closed");
                                }
                            };
                        }
                    }).topic(TX_DEMO_TOPIC_TOPIC, _ -> Decision.success()).build()) {
                tx.executeWithoutResult(_ -> {
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "kept", "v"));
                    nested.executeWithoutResult(status -> {
                        varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "undone", "v"));
                        status.setRollbackOnly();
                    });
                    assertThat(heard).containsExactly("Push transaction rolled back", "closed");
                });
                assertThat(heard.subList(2, heard.size())).containsExactly("pushed kept", "closed");
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(1L);
            }
        }
    }

    @Test
    void anActionThatComesAfterTheCommitRunsAtOnce() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(db.dataSource()));
            SpringTransactionBinding binding = new SpringTransactionBinding(db.dataSource());
            List<String> ran = new CopyOnWriteArrayList<>();
            tx.executeWithoutResult(_ -> {
                TransactionBinding.ActiveTransaction transaction = binding.current().orElseThrow();
                transaction.afterCommit(() -> ran.add("in time"));
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        transaction.afterCommit(() -> ran.add("late"));
                        ran.add("after the late one");
                    }
                });
            });
            assertThat(ran).containsExactly("in time", "late", "after the late one");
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

            try (Varde varde = Varde.builder(ds)
                .migrateSchema(false)
                .producerOnly()
                .transactionBinding(binding)
                .handler(new TxDemoTopic())
                .build()) {
                vardeRef.set(varde);
                varde.start();

                tx.executeWithoutResult(_ -> {
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "first", "v1"));
                    // Register an afterCommit action on the same SpringTransactionBinding that triggers another push
                    binding.current().orElseThrow().afterCommit(() -> {
                        if (followUpPushed.compareAndSet(false, true)) {
                            vardeRef.get().push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "from-after-commit", "v2"));
                        }
                    });
                });

                assertThat(followUpPushed).isTrue();
                // Both tasks MUST be persisted (the second ran on a fresh transaction, not the already-committed one)
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(2L);
            }
        }
    }

    /** Registers a callback of the application that pushes a task after the commit of the current transaction. */
    private static void pushAfterCommit(Varde varde, String identifier) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, identifier, "v"));
            }
        });
    }

    private static HikariDataSource pool(EmbeddedVardePostgres.TestDatabase db, boolean autoCommit) {
        HikariDataSource pool = new HikariDataSource();
        pool.setJdbcUrl(db.dataSource().getJdbcUrl());
        pool.setUsername(db.dataSource().getUsername());
        pool.setPassword(db.dataSource().getPassword());
        pool.setMaximumPoolSize(4);
        pool.setAutoCommit(autoCommit);
        return pool;
    }

    @ParameterizedTest(name = "auto-commit {0}, another push {1}")
    @CsvSource({ "true, never", "true, before", "true, after", "false, never", "false, before", "false, after" })
    void aPushFromAnAfterCommitCallbackCommitsByItself(boolean autoCommit, String otherPush) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase(); HikariDataSource ds = pool(db, autoCommit)) {
            DataSourceTransactionManager manager = new DataSourceTransactionManager(ds);
            SpringTransactionBinding.watch(manager);
            TransactionTemplate tx = new TransactionTemplate(manager);
            TransactionTemplate inner = new TransactionTemplate(manager);
            inner.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            AtomicInteger mistaken = new AtomicInteger();
            SpringTransactionBinding binding = new SpringTransactionBinding(ds);
            try (Varde varde = Varde.builder(ds)
                .migrateSchema(false)
                .producerOnly()
                .transactionBinding(binding)
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();
                tx.executeWithoutResult(_ -> {
                    if (otherPush.equals("before")) {
                        varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "other", "v"));
                    }
                    pushAfterCommit(varde, "outer");
                    inner.executeWithoutResult(_ -> pushAfterCommit(varde, "inner"));
                    if (otherPush.equals("after")) {
                        varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "other", "v"));
                    }
                    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            mistaken.addAndGet(binding.current().isPresent() ? 1 : 0);
                        }
                    });
                });
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(otherPush.equals("never") ? 2 : 3);
                assertThat(mistaken).as("callbacks that took the transaction for an open one").hasValue(0);

                tx.executeWithoutResult(status -> {
                    pushAfterCommit(varde, "rolled back");
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "other", "v"));
                    status.setRollbackOnly();
                });
                assertThat(varde.admin().searchByIdentifier("rolled back", 10)).isEmpty();
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(otherPush.equals("never") ? 2 : 3);
            }
        }
    }

    /** The connection of the outer transaction is still there, but nothing commits what would be written on it. */
    @Test
    void aPushInsideTheTransactionOfAnotherManagerFollowsTheOuterOne() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             EmbeddedVardePostgres.TestDatabase otherDb = EmbeddedVardePostgres.createDatabase(); HikariDataSource ds = pool(db, false)) {
            DataSourceTransactionManager manager = new DataSourceTransactionManager(ds);
            DataSourceTransactionManager otherManager = new DataSourceTransactionManager(otherDb.dataSource());
            SpringTransactionBinding.watch(manager);
            SpringTransactionBinding.watch(otherManager);
            TransactionTemplate tx = new TransactionTemplate(manager);
            TransactionTemplate other = new TransactionTemplate(otherManager);
            SpringTransactionBinding binding = new SpringTransactionBinding(ds);
            List<String> order = new ArrayList<>();
            try (Varde varde = Varde.builder(ds).migrateSchema(false).producerOnly().transactionBinding(binding)
                .handler(new TxDemoTopic()).build()) {
                varde.start();
                tx.executeWithoutResult(_ -> {
                    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            other.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "after commit", "v")));
                        }
                    });
                    other.executeWithoutResult(_ -> {
                        varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "inside", "v"));
                        TransactionBinding.ActiveTransaction active = binding.current().orElseThrow();
                        active.afterCommit(() -> order.add("committed"));
                        active.afterCompletion(committed -> order.add("completed " + committed));
                        active.afterCommit(() -> {
                            throw new IllegalStateException("simulated");
                        });
                    });
                    order.add("the inner one has ended");
                });
                assertThat(order).containsExactly("the inner one has ended", "committed", "completed true");
                assertThat(varde.admin().searchByIdentifier("inside", 10)).hasSize(1);
                assertThat(varde.admin().searchByIdentifier("after commit", 10)).hasSize(1);
                assertThat(TransactionSynchronizationManager.getResourceMap()).as("what is left on the thread").isEmpty();
            }
        }
    }

    @ParameterizedTest(name = "the application''s own transaction manager: {0}")
    @ValueSource(booleans = { false, true })
    void theAutoConfigurationWatchesTheTransactionManager(boolean ownManager) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase(); HikariDataSource ds = pool(db, false)) {
            ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataSourceTransactionManagerAutoConfiguration.class, VardeAutoConfiguration.class))
                .withBean(DataSource.class, () -> ds)
                .withBean(TxDemoTopic.class)
                .withPropertyValues("varde.migrate-schema=false", "varde.mode=producer-only");
            if (ownManager) {
                runner = runner.withBean("txManager", PlatformTransactionManager.class, () -> new DataSourceTransactionManager(ds));
            }
            runner.run(ctx -> {
                assertThat(ctx).hasNotFailed().hasSingleBean(PlatformTransactionManager.class);
                Varde varde = ctx.getBean(Varde.class);
                new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class))
                    .executeWithoutResult(_ -> pushAfterCommit(varde, "k"));
                assertThat(varde.admin().topic("tx.demo").stats().ready()).isEqualTo(1);
            });
        }
    }

    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void aPushThatMayBeLostIsLogged(CapturedOutput output) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds)); // not watched
            try (Varde varde = Varde.builder(ds)
                .migrateSchema(false)
                .producerOnly()
                .transactionBinding(new SpringTransactionBinding(ds))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();
                tx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "k", "v")));
                assertThat(output).doesNotContain("SpringTransactionBinding.watch");
                tx.executeWithoutResult(_ -> pushAfterCommit(varde, "late"));
                assertThat(output).contains("SpringTransactionBinding.watch(transactionManager)");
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
                .producerOnly()
                .heartbeatInterval(Duration.ofMillis(200))
                .nodeLease(Duration.ofSeconds(2))
                .observer(new ObservationVardeObserver(obsRegistry))
                .transactionBinding(new SpringTransactionBinding(ds))
                .handler(new TxDemoTopic())
                .build()) {
                varde.start();

                tx.executeWithoutResult(status -> {
                    varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "rb-obs", "v"));
                    // Span must NOT have stopped before transaction finishes
                    assertThat(stopped).isEmpty();
                    status.setRollbackOnly();
                });

                assertThat(stopped).hasSize(1);
                assertThat(stopped.getFirst().getError()).isNotNull();

                tx.executeWithoutResult(_ -> varde.push(TaskDraft.of(TX_DEMO_TOPIC_TOPIC, "ok-obs", "v")));
                assertThat(stopped).hasSize(2);
                assertThat(stopped.get(1).getError()).isNull();
            }
        }
    }
}
