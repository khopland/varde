package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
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

    @VardeName("bean-parent")
    static final class BeanParentHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) {
            task.push(TaskDraft.of(BeanChildHandler.class, task.identifier() + "-child", "child-payload"));
            return Decision.success();
        }
    }

    @VardeName("bean-child")
    static final class BeanChildHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20))
                .retention(Retention.allOutcomes(Duration.ofDays(7)));
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("bean-backlog")
    static final class BeanBacklogHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @Test
    void dryRunLineageTopicBeanDiscoveryAndHealthIndicatorDown() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeAdminAutoConfiguration.class,
                VardeHealthAutoConfiguration.class))
            .withBean("dataSource", DataSource.class, () -> dataSource, bd -> bd.setDestroyMethodName(""))
            .withBean("parentHandler", BeanParentHandler.class, BeanParentHandler::new)
            .withBean("childHandler", BeanChildHandler.class, BeanChildHandler::new)
            .withBean("lineageRetentionConfigurer", VardeConfigurer.class, () ->
                b -> b.defaultRetention(Retention.allOutcomes(Duration.ofDays(7))))
            .withBean("backlogHandler", BeanBacklogHandler.class, BeanBacklogHandler::new)
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.dedicated-heartbeat-pool=false"
            )
            .run(ctx -> {
                Varde varde = ctx.getBean(Varde.class);
                VardeAdmin admin = varde.admin();
                VardeAdminController controller = ctx.getBean(VardeAdminController.class);
                VardeActuatorEndpoint actuator = ctx.getBean(VardeActuatorEndpoint.class);
                VardeHealthIndicator healthIndicator = ctx.getBean(VardeHealthIndicator.class);
                MockMvc mvc = MockMvcBuilders.standaloneSetup(controller).build();

                // Push parent -> child lineage via auto-discovered @Bean TopicHandler
                long parentId = varde.push(TaskDraft.of(BeanParentHandler.class, "lin-1", "root-payload")).taskId();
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

                // Pause backlogTopic and push 3 tasks to test dry-run count/preview AND health status
                admin.pause(BeanBacklogHandler.class);
                varde.push(TaskDraft.of(BeanBacklogHandler.class, "b1", "1"));
                varde.push(TaskDraft.of(BeanBacklogHandler.class, "b2", "2"));
                varde.push(TaskDraft.of(BeanBacklogHandler.class, "b3", "3"));

                VardeAdmin.Selector sel = VardeAdmin.Selector.builder(BeanBacklogHandler.class).limit(2).build();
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

                Health health = healthIndicator.health();
                assertThat(health.getStatus()).isEqualTo(Status.UP);
            });
    }

    @Configuration
    static class BaseConfig {
        @VardeName("admin-demo")
        static final class AdminDemoHandler implements TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.pollInterval(Duration.ofMillis(50));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        }

        @Bean(destroyMethod = "")
        DataSource dataSource() {
            return dataSource;
        }

        @Bean
        AdminDemoHandler demoTopic() {
            return new AdminDemoHandler();
        }
    }
}
