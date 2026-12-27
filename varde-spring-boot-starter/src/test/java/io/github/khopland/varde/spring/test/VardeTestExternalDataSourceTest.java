package io.github.khopland.varde.spring.test;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.VardeProperties;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code @VardeTest} next to a {@code DataSource} the test supplies itself (as a Testcontainers
 * setup would): the embedded database stays out of the way and explicit properties still win.
 */
@SpringBootTest(classes = VardeTestExternalDataSourceTest.App.class, properties = "varde.node-lease=3s")
@VardeTest
class VardeTestExternalDataSourceTest {

    static final List<String> HANDLED = new CopyOnWriteArrayList<>();

    static final TopicRef<String> JOBS_HANDLER_TOPIC = TopicRef.of("vt-ext-jobs", String.class);
    static class JobsHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return JOBS_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) {
            HANDLED.add(String.valueOf(task.payload()));
            return Decision.success();
        }
    }

    @Autowired ApplicationContext context;
    @Autowired DataSource dataSource;
    @Autowired EmbeddedVardePostgres.TestDatabase externalDatabase;
    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired VardeProperties properties;

    @Test
    void usesTheSuppliedDataSourceAndKeepsExplicitProperties() {
        assertThat(context.containsBean("vardeTestDatabase")).isFalse();
        assertThat(dataSource).isSameAs(externalDatabase.dataSource());
        assertThat(properties.getNodeLease()).isEqualTo(Duration.ofSeconds(3));
    }

    @Test
    void drainsDelayedWorkWithTheMovableClock() {
        varde.push(TaskDraft.builder(JOBS_HANDLER_TOPIC, "j-1").payload("hello").delay(Duration.ofDays(1)).build());
        assertThat(tester.drain(JOBS_HANDLER_TOPIC)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
        assertThat(HANDLED).contains("hello");
    }

    @SpringBootApplication
    static class App {

        @Bean(destroyMethod = "close")
        EmbeddedVardePostgres.TestDatabase externalDatabase() {
            return EmbeddedVardePostgres.createDatabase();
        }

        @Bean
        DataSource dataSource(EmbeddedVardePostgres.TestDatabase externalDatabase) {
            return externalDatabase.dataSource();
        }

        @Bean
        JobsHandler jobsHandler() {
            return new JobsHandler();
        }
    }
}
