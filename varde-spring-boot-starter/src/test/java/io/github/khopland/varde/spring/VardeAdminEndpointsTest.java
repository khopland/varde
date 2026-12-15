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
import io.github.khopland.varde.VardeAdminObserver;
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
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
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
                    "admin-demo", "rate-limit", 50, Duration.ofSeconds(1), 20, null, null);
                VardeAdmin.RateLimitOverride rl = (VardeAdmin.RateLimitOverride) updated.get("rateLimit");
                assertThat(rl.permits()).isEqualTo(50);
                assertThat(rl.burst()).isEqualTo(20);

                assertThat(actuator.clearRateLimit("admin-demo")).containsEntry("cleared", true);

                mvc.perform(delete("/varde/admin/rate-limits/admin-demo"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(false));

                // MVC: 400 Bad Request on invalid rate-limit & dry-run inputs
                mvc.perform(put("/varde/admin/rate-limits/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":0,\"per\":\"PT1S\"}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").exists());

                mvc.perform(put("/varde/admin/rate-limits/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":10}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").exists());

                mvc.perform(post("/varde/admin/topics/admin-demo/dry-run")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").exists());
            });
    }

    @Test
    void dryRunLineageTopicBeanDiscoveryAndHealthIndicatorDown() throws Exception {
        TopicRef<String> parentTopic = TopicRef.of("bean-parent", String.class);
        TopicRef<String> childTopic = TopicRef.of("bean-child", String.class);
        TopicRef<String> backlogTopic = TopicRef.of("bean-backlog", String.class);

        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeAdminAutoConfiguration.class,
                VardeHealthAutoConfiguration.class))
            .withBean("dataSource", DataSource.class, () -> dataSource, bd -> bd.setDestroyMethodName(""))
            .withBean("parentTopicReg", Varde.TopicRegistration.class, () ->
                Varde.TopicRegistration.of(
                    parentTopic,
                    TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                    task -> {
                        task.push(TaskDraft.of(childTopic, task.identifier() + "-child", "child-payload"));
                        return Decision.success();
                    }))
            .withBean("childTopicReg", Varde.TopicRegistration.class, () ->
                Varde.TopicRegistration.of(
                    childTopic,
                    TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                    _ -> Decision.success()))
            .withBean("backlogTopicReg", Varde.TopicRegistration.class, () ->
                Varde.TopicRegistration.of(
                    backlogTopic,
                    TopicOptions.builder().pollInterval(Duration.ofSeconds(30)).build(),
                    _ -> Decision.success()))
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.dedicated-heartbeat-pool=false",
                "varde.topics.bean-backlog.health.max-backlog=1"
            )
            .run(ctx -> {
                Varde varde = ctx.getBean(Varde.class);
                VardeAdmin admin = varde.admin();
                VardeAdminController controller = ctx.getBean(VardeAdminController.class);
                VardeActuatorEndpoint actuator = ctx.getBean(VardeActuatorEndpoint.class);
                VardeHealthIndicator healthIndicator = ctx.getBean(VardeHealthIndicator.class);
                MockMvc mvc = MockMvcBuilders.standaloneSetup(controller).build();

                // Push parent -> child lineage via auto-discovered @Bean TopicRegistration
                long parentId = varde.push(TaskDraft.of(parentTopic, "lin-1", "root-payload")).taskId();
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (admin.lineage(parentId).size() < 2 && System.nanoTime() < deadline) {
                    Thread.sleep(25);
                }
                List<VardeAdmin.TaskSummary> tree = admin.lineage(parentId);
                assertThat(tree).hasSize(2);
                long childId = tree.get(1).taskId();
                // Querying from child also returns the full tree
                assertThat(admin.lineage(childId)).extracting(VardeAdmin.TaskSummary::taskId)
                    .containsExactly(parentId, childId);

                mvc.perform(get("/varde/admin/tasks/" + childId + "/lineage"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(2))
                    .andExpect(jsonPath("$[0].taskId").value(parentId))
                    .andExpect(jsonPath("$[1].parentId").value(parentId));

                // Pause backlogTopic and push 3 tasks to test dry-run count/preview AND health DOWN
                admin.pause(backlogTopic);
                varde.push(TaskDraft.of(backlogTopic, "b1", "1"));
                varde.push(TaskDraft.of(backlogTopic, "b2", "2"));
                varde.push(TaskDraft.of(backlogTopic, "b3", "3"));

                VardeAdmin.Selector sel = VardeAdmin.Selector.builder(backlogTopic).limit(2).build();
                assertThat(admin.count(VardeAdmin.SelectorScope.QUEUE, sel)).isEqualTo(3);
                assertThat(admin.preview(VardeAdmin.SelectorScope.QUEUE, sel)).hasSize(2);

                mvc.perform(post("/varde/admin/topics/bean-backlog/dry-run")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"scope\":\"QUEUE\",\"limit\":2}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.count").value(3))
                    .andExpect(jsonPath("$.preview.length()").value(2));

                Map<String, Object> actDryRun = actuator.action(
                    "bean-backlog", "dry-run", null, null, null, 2, VardeAdmin.SelectorScope.QUEUE);
                assertThat(actDryRun.get("count")).isEqualTo(3L);

                // VardeHealthIndicator maps DEGRADED to UP with degraded=true and topic breach details
                Health health = healthIndicator.health();
                assertThat(health.getStatus()).isEqualTo(Status.UP);
                assertThat(health.getDetails()).containsEntry("degraded", true);
                assertThat(health.getDetails()).containsKey("topics");
                @SuppressWarnings("unchecked")
                Map<String, io.github.khopland.varde.VardeHealth.TopicHealth> topics =
                    (Map<String, io.github.khopland.varde.VardeHealth.TopicHealth>) health.getDetails().get("topics");
                assertThat(topics.get("bean-backlog").violations()).isNotEmpty();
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

    @Test
    void autoDiscoversAdminObserverBeanAndPropagatesMvcPrincipalAsActor() throws Exception {
        List<VardeAdminObserver.Event> audit = new CopyOnWriteArrayList<>();

        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withBean("auditObserver", VardeAdminObserver.class, () -> audit::add)
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.dedicated-heartbeat-pool=false"
            )
            .run(ctx -> {
                VardeAdminController controller = ctx.getBean(VardeAdminController.class);
                MockMvc mvc = MockMvcBuilders.standaloneSetup(controller).build();

                mvc.perform(post("/varde/admin/topics/admin-demo/pause").principal(() -> "saksbehandler-42"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.paused").value(true));

                mvc.perform(post("/varde/admin/topics/admin-demo/resume").principal(() -> "saksbehandler-42"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.resumed").value(true));

                assertThat(audit).hasSize(2);
                assertThat(audit.get(0).actor()).isEqualTo("saksbehandler-42");
                assertThat(audit.get(0).action()).isEqualTo(VardeAdminObserver.Action.PAUSE);
                assertThat(audit.get(0).topic()).isEqualTo("admin-demo");
                assertThat(audit.get(0).affected()).isEqualTo(1);
                assertThat(audit.get(1).actor()).isEqualTo("saksbehandler-42");
                assertThat(audit.get(1).action()).isEqualTo(VardeAdminObserver.Action.RESUME);
                assertThat(audit.get(1).affected()).isEqualTo(1);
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
