package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.quarkus.VardeConfigurer;
import io.github.khopland.varde.quarkus.VardeTask;

import io.agroal.api.AgroalDataSource;
import io.quarkus.agroal.DataSource;
import io.quarkus.test.QuarkusExtensionTest;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.MDC;

/** Options from the configuration, and a data source that isn't the default one. */
class ConfigurationTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.varde.data-source", "queue")
        .overrideConfigKey("quarkus.datasource.queue.db-kind", "postgresql")
        .overrideConfigKey("quarkus.datasource.queue.jdbc.url", "${quarkus.datasource.jdbc.url}")
        .overrideConfigKey("quarkus.datasource.queue.username", "postgres")
        .overrideConfigKey("quarkus.datasource.queue.password", "postgres")
        .overrideConfigKey("quarkus.datasource.queue.jdbc.max-size", "7")
        .overrideConfigKey("quarkus.hibernate-orm.enabled", "false")
        .overrideRuntimeConfigKey("quarkus.varde.schema", "queue")
        .overrideRuntimeConfigKey("quarkus.varde.node-name", "tester")
        .overrideRuntimeConfigKey("quarkus.varde.headers.propagate", "tenant-id,shop")
        .overrideRuntimeConfigKey("quarkus.varde.headers.mdc.shop", "shopName")
        .overrideRuntimeConfigKey("quarkus.varde.defaults.concurrency", "3")
        .overrideRuntimeConfigKey("quarkus.varde.defaults.retry.initial-delay", "2s")
        .overrideRuntimeConfigKey("quarkus.varde.topics.\"mail.send\".ordering", "fair")
        .overrideRuntimeConfigKey("quarkus.varde.topics.\"mail.send\".concurrency", "2")
        .overrideRuntimeConfigKey("quarkus.varde.topics.\"mail.send\".max-concurrency-per-key", "1")
        .overrideRuntimeConfigKey("quarkus.varde.topics.\"mail.send\".retry.max-attempts", "9")
        .overrideRuntimeConfigKey("quarkus.varde.topics.\"mail.send\".health.max-queue-size", "100");

    static final List<String> SEEN = new CopyOnWriteArrayList<>();
    static final TopicRef<String> MAIL = TopicRef.of("mail.send", String.class);

    @ApplicationScoped
    static class Jobs {
        @Inject
        Varde varde;
        @Inject
        @DataSource("queue")
        AgroalDataSource queue;

        @VardeTask(name = "mail.send", concurrency = 8)
        void send(Task<String> task) {
            SEEN.add(task.payload() + ":" + MDC.get("shopName"));
            CommitHook hook = connection -> {
                try (var statement = connection.createStatement()) {
                    statement.execute("create table hooked as select 1 as one");
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            };
            if ("hook".equals(task.payload())) {
                task.onCommit(hook);
            }
        }

        @Transactional
        void pushThenFail() throws SQLException {
            varde.push(MAIL, "lost", "lost");
            try (Connection connection = queue.getConnection(); var statement = connection.createStatement();
                 ResultSet rows = statement.executeQuery("select count(*) from queue.run_queue where identifier = 'lost'")) {
                rows.next();
                SEEN.add("seen in the transaction: " + rows.getInt(1));
            }
            throw new IllegalStateException("rolled back");
        }
    }

    @Singleton
    @Priority(1)
    static class Last implements VardeConfigurer {
        @Override
        public void configure(Varde.Builder builder) {
            SEEN.add("last");
        }
    }

    @Singleton
    @Priority(2)
    static class First implements VardeConfigurer {
        @Override
        public void configure(Varde.Builder builder) {
            SEEN.add("first");
        }
    }

    @Inject
    Varde varde;
    @Inject
    Jobs jobs;
    @Inject
    @DataSource("queue")
    AgroalDataSource queue;

    @Test
    void theConfigurationWinsOverTheAnnotation() {
        TopicOptions options = Objects.requireNonNull(((VardeEngine) varde).registeredTopicOptions("mail.send"));
        assertThat(options.ordering()).isEqualTo(Ordering.FAIR);
        assertThat(options.concurrency()).isEqualTo(2);
        assertThat(options.maxConcurrencyPerKey()).isEqualTo(1);
        assertThat(options.retryPolicy().maxAttempts()).isEqualTo(9);
        assertThat(options.retryPolicy().initialDelay()).isEqualTo(Duration.ofSeconds(2));
        assertThat(varde.admin().cluster().nodes()).anyMatch(node -> node.name().equals("tester"));
        assertThat(SEEN).containsSubsequence("first", "last");
    }

    @Test
    void tasksAndHooksUseTheNamedDataSource() throws SQLException {
        varde.push(TaskDraft.builder(MAIL, "1").payload("hook").header("shop", "oslo").build());
        await(SEEN, () -> SEEN.contains("hook:oslo"));
        await("the hook", () -> {
            try (Connection connection = queue.getConnection(); var statement = connection.createStatement();
                 ResultSet rows = statement.executeQuery("select to_regclass('hooked') is not null")) {
                rows.next();
                return rows.getBoolean(1);
            } catch (SQLException e) {
                throw new AssertionError(e);
            }
        });
        assertThatThrownBy(jobs::pushThenFail).hasMessage("rolled back");
        assertThat(SEEN).contains("seen in the transaction: 1");
        assertThat(varde.admin().searchByIdentifier("lost", 1)).isEmpty();
    }
}
