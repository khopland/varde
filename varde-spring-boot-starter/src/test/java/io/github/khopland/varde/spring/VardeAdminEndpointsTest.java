package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.steps.BatchContext;
import io.github.khopland.varde.steps.BatchContextRegistration;
import io.github.khopland.varde.steps.BatchKey;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.Steps;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class VardeAdminEndpointsTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource dataSource;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
        cfg.setMaximumPoolSize(6);
        dataSource = new HikariDataSource(cfg);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (dataSource != null) {
            dataSource.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void actuatorEndpointRegisteredByDefaultAndMvcControllerOptIn() {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withPropertyValues("varde.auto-start=false")
            .run(ctx -> {
                assertThat(ctx).hasSingleBean(VardeActuatorEndpoint.class);
                assertThat(ctx).doesNotHaveBean(VardeAdminController.class);
            });

        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withPropertyValues(
                "varde.auto-start=false",
                "varde.admin.enabled=true",
                "management.endpoint.varde.enabled=false"
            )
            .run(ctx -> {
                assertThat(ctx).hasSingleBean(VardeAdminController.class);
                assertThat(ctx).doesNotHaveBean(VardeActuatorEndpoint.class);
            });
    }

    @Test
    void mvcControllerAndActuatorEndpointOperateOnRealVarde() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.dedicated-heartbeat-pool=false"
            )
            .run(ctx -> {
                VardeAdminController controller = ctx.getBean(VardeAdminController.class);
                VardeActuatorEndpoint actuator = ctx.getBean(VardeActuatorEndpoint.class);
                MockMvc mvc = MockMvcBuilders.standaloneSetup(controller).build();

                // MVC: list topics & stats
                mvc.perform(get("/varde/admin/topics"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].name").exists());

                // MVC: pause & resume
                mvc.perform(post("/varde/admin/topics/admin-demo/pause"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.paused").value(true));
                mvc.perform(post("/varde/admin/topics/admin-demo/resume"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.resumed").value(true));

                // MVC: live DB-backed rate limits
                mvc.perform(put("/varde/admin/rate-limits/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":25,\"per\":\"PT5S\",\"burst\":10}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.topic").value("admin-demo"))
                    .andExpect(jsonPath("$.permits").value(25))
                    .andExpect(jsonPath("$.burst").value(10));

                mvc.perform(get("/varde/admin/rate-limits"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].topic").value("admin-demo"));

                // Actuator: overview, topic detail, write rate-limit, delete rate-limit
                assertThat(actuator.overview()).containsKeys("health", "topics", "nodes", "snapshots", "rateLimits");
                assertThat(actuator.topic("admin-demo")).containsKeys("stats", "deadLetters", "activeTasks");

                Map<String, Object> updated = actuator.action(
                    "admin-demo", "rate-limit", 50, Duration.ofSeconds(1), 20, null);
                VardeAdmin.RateLimitOverride rl = (VardeAdmin.RateLimitOverride) updated.get("rateLimit");
                assertThat(rl.permits()).isEqualTo(50);
                assertThat(rl.burst()).isEqualTo(20);

                assertThat(actuator.clearRateLimit("admin-demo")).containsEntry("cleared", true);

                mvc.perform(delete("/varde/admin/rate-limits/admin-demo"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(false));
            });
    }

    @Test
    void autoDiscoversBatchContextRegistrationBeans() throws Exception {
        BatchKey<StagedAudit> auditKey = BatchKey.of("staged-audit");
        List<String> flushed = new CopyOnWriteArrayList<>();
        TopicRef<String> topic = TopicRef.of("ctx-spring-topic", String.class);

        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class))
            .withBean(DataSource.class, () -> dataSource)
            .withBean("auditContext", BatchContextRegistration.class, () ->
                BatchContextRegistration.<StagedAudit>builder("staged-audit", (t, tasks) -> new StagedAudit(flushed))
                    .bind(auditKey)
                    .topics(topic)
                    .build())
            .withBean("ctxTopic", VardeConfigurer.class, () -> builder -> {
                Pipeline.Fragment<String> fragment = Pipeline.<String>fragment()
                    .withEach(Steps.<String>each((task, s) -> {
                            s.get(auditKey).stage(task, task.payload());
                            return Decision.success();
                        })
                        .named("record")
                        .requires(auditKey))
                    .build();
                builder.topicPipeline(
                    topic,
                    TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                    fragment
                );
            })
            .withPropertyValues("varde.dedicated-heartbeat-pool=false")
            .run(ctx -> {
                Varde varde = ctx.getBean(Varde.class);
                varde.push(TaskDraft.of(topic, "k1", "hello-context"));
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (flushed.isEmpty() && System.nanoTime() < deadline) {
                    Thread.sleep(25);
                }
                assertThat(flushed).containsExactly("hello-context");
            });
    }

    private static final class StagedAudit implements BatchContext {
        private final List<String> sink;
        private final Map<Long, String> staged = new java.util.LinkedHashMap<>();

        StagedAudit(List<String> sink) {
            this.sink = sink;
        }

        void stage(Task<?> task, String value) {
            staged.put(task.id(), value);
        }

        @Override
        public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
            for (Task<?> task : BatchContext.succeededWildcard(tasks, decisions)) {
                String v = staged.get(task.id());
                if (v != null) {
                    sink.add(v);
                }
            }
            return decisions;
        }
    }

    @Configuration
    static class BaseConfig {
        static final TopicRef<String> DEMO = TopicRef.of("admin-demo", String.class);

        @Bean(destroyMethod = "")
        DataSource dataSource() {
            return dataSource;
        }

        @Bean
        VardeConfigurer demoTopic() {
            return builder -> builder.topic(
                DEMO,
                TopicOptions.builder().pollInterval(Duration.ofMillis(50)).build(),
                _ -> Decision.success()
            );
        }
    }
}
