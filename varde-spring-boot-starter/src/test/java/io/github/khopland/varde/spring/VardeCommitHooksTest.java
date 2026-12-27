package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.util.List;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Spring JDBC and {@link VardeCommitTransaction} adapters for {@link Task#onCommit}. */
@SpringBootTest(classes = VardeCommitHooksTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeCommitHooksTest {

    static final TopicRef<String> JDBC_CLIENT = TopicRef.of("hook-jdbc-client", String.class);
    static final TopicRef<String> JDBC_TEMPLATE = TopicRef.of("hook-jdbc-template", String.class);
    static final TopicRef<String> BOUND_TX = TopicRef.of("hook-bound-tx", String.class);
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

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired JdbcTemplate jdbc;
    @Autowired DataSource dataSource;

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

    @SpringBootApplication
    static class App {
        @Bean
        VardeConfigurer handlers(JdbcClient jdbcClient, VardeCommitTransaction commitTx) {
            Handlers h = new Handlers(jdbcClient, commitTx);
            return varde -> varde
                .topic(JDBC_CLIENT, opts -> opts.retryPolicy(RetryPolicy.none()), h::withJdbcClient)
                .topic(JDBC_TEMPLATE, opts -> opts.retryPolicy(RetryPolicy.none()), h::withJdbcTemplate)
                .topic(BOUND_TX, opts -> opts.retryPolicy(RetryPolicy.none()), h::withBoundTx)
                .topic(ROLLBACK, opts -> opts.retryPolicy(RetryPolicy.none()), h::withRollback);
        }
    }
}
