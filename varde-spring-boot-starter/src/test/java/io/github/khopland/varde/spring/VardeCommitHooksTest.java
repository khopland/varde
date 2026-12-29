package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;
import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.orm.jpa.EntityManagerHolder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Spring JDBC and {@link VardeCommitTransaction} adapters for {@link Task#onCommit}. */
@SpringBootTest(classes = VardeCommitHooksTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeCommitHooksTest {

    static final TopicRef<String> JDBC_CLIENT = TopicRef.of("hook-jdbc-client", String.class);
    static final TopicRef<String> JDBC_TEMPLATE = TopicRef.of("hook-jdbc-template", String.class);
    static final TopicRef<String> BOUND_TX = TopicRef.of("hook-bound-tx", String.class);
    static final TopicRef<String> BOUND_ACTION = TopicRef.of("hook-bound-action", String.class);
    static final TopicRef<String> BOUND_ACTION_NO_RETRY = TopicRef.of("hook-bound-action-no-retry", String.class);
    static final TopicRef<String> FOLLOW_UP = TopicRef.of("hook-follow-up", String.class);
    static final TopicRef<String> ROLLBACK = TopicRef.of("hook-rollback", String.class);

    static class Handlers {
        private final JdbcClient injectedClient;
        private final VardeCommitTransaction commitTx;

        Handlers(JdbcClient injectedClient, VardeCommitTransaction commitTx) {
            this.injectedClient = injectedClient;
            this.commitTx = commitTx;
        }

        public Decision withJdbcClient(Task<String> task) {
            task.onCommit(VardeCommitHooks.jdbcClient(jdbc ->
                jdbc.sql("INSERT INTO commit_hook_log (kind, val) VALUES (:k, :v)")
                    .param("k", "jdbcClient")
                    .param("v", task.payload())
                    .update()
            ));
            return Decision.success();
        }

        public Decision withJdbcTemplate(Task<String> task) {
            task.onCommit(VardeCommitHooks.jdbcTemplate(jdbc ->
                jdbc.update("INSERT INTO commit_hook_log (kind, val) VALUES (?, ?)", "jdbcTemplate", task.payload())
            ));
            return Decision.success();
        }

        public Decision withBoundTx(Task<String> task) {
            task.onCommit(commitTx.bind(() ->
                injectedClient.sql("INSERT INTO commit_hook_log (kind, val) VALUES (:k, :v)")
                    .param("k", "boundTx")
                    .param("v", task.payload())
                    .update()
            ));
            return Decision.success();
        }

        public Decision withRollback(Task<String> task) {
            task.onCommit(VardeCommitHooks.jdbcClient(jdbc -> {
                jdbc.sql("INSERT INTO commit_hook_log (kind, val) VALUES (:k, :v)")
                    .param("k", "shouldRollback")
                    .param("v", task.payload())
                    .update();
                throw new IllegalStateException("boom inside onCommit");
            }));
            return Decision.success();
        }
    }

    /** What {@link #BOUND_ACTION} does in its transaction. */
    static volatile Runnable action = () -> {};

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired JdbcTemplate jdbc;
    @Autowired DataSource dataSource;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired VardeCommitTransaction commitTx;

    @BeforeEach
    void setupTable() {
        jdbc.execute("CREATE TABLE IF NOT EXISTS commit_hook_log (kind TEXT NOT NULL, val TEXT NOT NULL)");
        jdbc.execute("TRUNCATE TABLE commit_hook_log");
    }

    @Test
    void commitsJdbcClientJdbcTemplateAndBoundTransactionAtomically() {
        varde.push(JDBC_CLIENT, "1", "a");
        varde.push(JDBC_TEMPLATE, "2", "b");
        varde.push(BOUND_TX, "4", "d");

        tester.drain(JDBC_CLIENT.name());
        tester.drain(JDBC_TEMPLATE.name());
        tester.drain(BOUND_TX.name());

        VardeAssertions.assertThat(tester).task(JDBC_CLIENT.name(), "1").succeeded();
        VardeAssertions.assertThat(tester).task(JDBC_TEMPLATE.name(), "2").succeeded();
        VardeAssertions.assertThat(tester).task(BOUND_TX.name(), "4").succeeded();

        List<String> rows = jdbc.queryForList("SELECT kind || '=' || val FROM commit_hook_log ORDER BY kind", String.class);
        assertThat(rows).containsExactly("boundTx=d", "jdbcClient=a", "jdbcTemplate=b");
    }

    @Test
    void rollsBackWriteWhenOnCommitHookThrows() {
        varde.push(ROLLBACK, "r-1", "bad");
        tester.drain(ROLLBACK.name());

        VardeAssertions.assertThat(tester)
            .task(ROLLBACK.name(), "r-1")
            .deadLettered()
            .withError(IllegalStateException.class, "boom inside onCommit");

        Integer count = jdbc.queryForObject("SELECT count(*) FROM commit_hook_log", Integer.class);
        assertThat(count).isZero();
    }

    @Test
    void callbacksOfTheBoundTransactionHearHowItEnded() {
        List<String> heard = new CopyOnWriteArrayList<>();
        action = () -> {
            jdbc.update("INSERT INTO commit_hook_log (kind, val) VALUES ('callback', 'x')");
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void beforeCommit(boolean readOnly) {
                    heard.add("beforeCommit, active " + TransactionSynchronizationManager.isActualTransactionActive());
                }

                @Override
                public void beforeCompletion() {
                    heard.add("beforeCompletion");
                }

                @Override
                public void afterCommit() {
                    heard.add("afterCommit, sees " + jdbc.queryForObject("SELECT count(*) FROM commit_hook_log", Integer.class));
                }

                @Override
                public void afterCompletion(int status) {
                    heard.add("afterCompletion " + status);
                }
            });
            if (heard.isEmpty()) {
                throw new IllegalStateException("the first attempt fails");
            }
        };
        varde.push(BOUND_ACTION, "b-1", "x");
        tester.drain(BOUND_ACTION);
        tester.assertSucceeded(BOUND_ACTION, "b-1");

        assertThat(heard).containsExactly("beforeCompletion", "afterCompletion " + TransactionSynchronization.STATUS_ROLLED_BACK,
            "beforeCommit, active true", "beforeCompletion", "afterCommit, sees 1",
            "afterCompletion " + TransactionSynchronization.STATUS_COMMITTED);
    }

    @Test
    void aRollbackThatTheActionSwallowedStillRollsBack() {
        AtomicInteger runs = new AtomicInteger();
        action = () -> {
            try {
                new TransactionTemplate(transactionManager).executeWithoutResult(_ -> {
                    jdbc.update("INSERT INTO commit_hook_log (kind, val) VALUES ('half', 'x')");
                    if (runs.incrementAndGet() == 1) {
                        throw new IllegalStateException("half done");
                    }
                });
            } catch (IllegalStateException e) {
                // as application code does that goes on without the part that failed
            }
        };
        varde.push(BOUND_ACTION, "b-2", "x");
        tester.drain(BOUND_ACTION);

        tester.assertSucceeded(BOUND_ACTION, "b-2");
        assertThat(runs).as("the half that was marked for rollback must not commit").hasValue(2);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM commit_hook_log", Integer.class)).isEqualTo(1);
    }

    @Test
    void connectionsOfOtherDataSourcesGoBack() throws Exception {
        try (HikariDataSource other = new HikariDataSource()) {
            other.setDataSource(dataSource);
            other.setMaximumPoolSize(1);
            JdbcTemplate otherJdbc = new JdbcTemplate(other);
            action = () -> otherJdbc.queryForObject("SELECT 1", Integer.class);
            varde.push(BOUND_ACTION, "b-3", "x");
            tester.drain(BOUND_ACTION);
            tester.assertSucceeded(BOUND_ACTION, "b-3");
            assertThat(other.getHikariPoolMXBean().getActiveConnections()).isZero();
        }
    }

    @Test
    void whatTheActionPushesIsAnnouncedOnceItCommitted() {
        action = () -> varde.push(TaskDraft.of(FOLLOW_UP, "f-1", "x"));
        varde.push(BOUND_ACTION, "b-4", "x");
        tester.drain(BOUND_ACTION);
        tester.assertSucceeded(BOUND_ACTION, "b-4");
        tester.assertPushed(FOLLOW_UP, 1);
    }

    @Test
    void nonClosingConnectionGuardsTransactionBoundaries() throws Exception {
        try (Connection real = dataSource.getConnection()) {
            CommitConnectionDataSource ds = new CommitConnectionDataSource(real);
            Connection wrapped = ds.getConnection();
            assertThat(ds.shouldClose(wrapped)).isFalse();
            wrapped.close();
            assertThat(real.isClosed()).isFalse();
            assertThatThrownBy(wrapped::commit).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(wrapped::rollback).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> wrapped.setAutoCommit(true)).isInstanceOf(UnsupportedOperationException.class);
        }
    }

    private static EntityManager entityManager() {
        return Mockito.mock(EntityManager.class);
    }

    @Test
    void failsFastAndRollsBackWhenJpaEntityManagerHolderIsBoundInsideOnCommit() {
        Object fakeEmf = new Object();
        action = () -> {
            jdbc.update("INSERT INTO commit_hook_log (kind, val) VALUES ('beforeJpa', 'shouldRollback')");
            TransactionSynchronizationManager.bindResource(fakeEmf, new EntityManagerHolder(entityManager()));
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void beforeCompletion() {
                    TransactionSynchronizationManager.unbindResourceIfPossible(fakeEmf);
                }
            });
        };

        varde.push(BOUND_ACTION_NO_RETRY, "jpa-1", "x");
        tester.drain(BOUND_ACTION_NO_RETRY);

        VardeAssertions.assertThat(tester)
            .task(BOUND_ACTION_NO_RETRY, "jpa-1")
            .deadLettered()
            .withError(IllegalStateException.class, "docs/tasks.md#spring-data-jpa-and-hibernate");

        Integer count = jdbc.queryForObject("SELECT count(*) FROM commit_hook_log", Integer.class);
        assertThat(count).as("completion transaction must roll back when JPA EntityManagerHolder is detected").isZero();
        assertThat(TransactionSynchronizationManager.getResource(fakeEmf)).isNull();
    }

    @Test
    void failsFastForEntityManagerHolderSubclassBoundInsideOnCommit() {
        class CustomEntityManagerHolder extends EntityManagerHolder {
            CustomEntityManagerHolder(EntityManager entityManager) {
                super(entityManager);
            }
        }

        Object fakeEmf = new Object();
        action = () -> {
            TransactionSynchronizationManager.bindResource(fakeEmf, new CustomEntityManagerHolder(entityManager()));
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void beforeCompletion() {
                    TransactionSynchronizationManager.unbindResourceIfPossible(fakeEmf);
                }
            });
        };

        varde.push(BOUND_ACTION_NO_RETRY, "jpa-2", "x");
        tester.drain(BOUND_ACTION_NO_RETRY);

        VardeAssertions.assertThat(tester)
            .task(BOUND_ACTION_NO_RETRY, "jpa-2")
            .deadLettered()
            .withError(IllegalStateException.class, "EntityManagerHolder");
        assertThat(TransactionSynchronizationManager.getResource(fakeEmf)).isNull();
    }

    @Test
    void failsFastWhenEntityManagerHolderWasAlreadyBoundWithoutActiveTransaction() throws Exception {
        Object fakeEmf = new Object();
        AtomicInteger actionRuns = new AtomicInteger();
        TransactionSynchronizationManager.bindResource(fakeEmf, new EntityManagerHolder(entityManager()));
        try (Connection real = dataSource.getConnection()) {
            assertThatThrownBy(() -> commitTx.bind(actionRuns::incrementAndGet).onCommit(real))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("EntityManagerHolder")
                .hasMessageContaining("JdbcClient")
                .hasMessageContaining("task.complete()")
                .hasMessageContaining("docs/tasks.md#spring-data-jpa-and-hibernate");
            assertThat(actionRuns).as("action should not run when EntityManagerHolder is already bound without an active transaction").hasValue(0);
        } finally {
            TransactionSynchronizationManager.unbindResourceIfPossible(fakeEmf);
        }
    }

    @Test
    void allowsEntityManagerHolderWhenSpringTransactionIsAlreadyActive() throws Exception {
        Object fakeEmf = new Object();
        AtomicInteger actionRuns = new AtomicInteger();
        try (Connection real = dataSource.getConnection()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> {
                TransactionSynchronizationManager.bindResource(fakeEmf, new EntityManagerHolder(entityManager()));
                try {
                    try {
                        commitTx.bind(actionRuns::incrementAndGet).onCommit(real);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                } finally {
                    TransactionSynchronizationManager.unbindResourceIfPossible(fakeEmf);
                }
            });
        }
        assertThat(actionRuns).hasValue(1);
    }

    @SpringBootApplication
    static class App {
        @Bean
        VardeConfigurer handlers(JdbcClient jdbcClient, VardeCommitTransaction commitTx) {
            Handlers h = new Handlers(jdbcClient, commitTx);
            return varde -> varde
                .topic(JDBC_CLIENT, opts -> opts.retryPolicy(RetryPolicy.none()), h::withJdbcClient)
                .topic(JDBC_TEMPLATE, opts -> opts.retryPolicy(RetryPolicy.none()), h::withJdbcTemplate)
                .topic(BOUND_TX, opts -> opts.retryPolicy(RetryPolicy.none()), h::withBoundTx)
                .topic(BOUND_ACTION, opts -> opts.retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1))),
                    task -> {
                        task.onCommit(commitTx.bind(() -> action.run()));
                        return Decision.success();
                    })
                .topic(BOUND_ACTION_NO_RETRY, opts -> opts.retryPolicy(RetryPolicy.none()),
                    task -> {
                        task.onCommit(commitTx.bind(() -> action.run()));
                        return Decision.success();
                    })
                .topic(FOLLOW_UP, _ -> Decision.success())
                .topic(ROLLBACK, opts -> opts.retryPolicy(RetryPolicy.none()), h::withRollback);
        }
    }
}
