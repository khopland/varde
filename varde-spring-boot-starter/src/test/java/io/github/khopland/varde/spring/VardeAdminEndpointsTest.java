package io.github.khopland.varde.spring;


import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.SelectorScope;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicRef;
import java.lang.reflect.Method;
import java.security.Principal;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.InvocationContext;
import org.springframework.boot.actuate.endpoint.OperationType;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.invoke.reflect.OperationMethod;
import org.springframework.boot.actuate.endpoint.invoke.reflect.ReflectiveOperationInvoker;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class VardeAdminEndpointsTest {

    private static EmbeddedVardePostgres.TestDatabase database;
    private static HikariDataSource dataSource;

    @BeforeAll
    static void openDatabase() {
        database = EmbeddedVardePostgres.createDatabase();
        dataSource = database.dataSource();
    }

    @AfterAll
    static void closeDatabase() {
        if (database != null) {
            database.close();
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
                try (var conn = ctx.getBean(DataSource.class).getConnection(); var st = conn.createStatement()) {
                    st.execute("INSERT INTO varde.topic (name) VALUES ('etag-topic') ON CONFLICT (name) DO NOTHING");
                }
                VardeAdminController controller = ctx.getBean(VardeAdminController.class);
                VardeRateLimitController rateLimitController = ctx.getBean(VardeRateLimitController.class);
                VardeActuatorEndpoint actuator = ctx.getBean(VardeActuatorEndpoint.class);
                MockMvc mvc = MockMvcBuilders.standaloneSetup(controller, rateLimitController).build();

                // MVC: list topics & stats
                mvc.perform(get("/varde/admin/topics"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].name").exists())
                    .andExpect(jsonPath("$[0].retention.succeeded").isNotEmpty())
                    .andExpect(jsonPath("$[0].retention.filtered").isNotEmpty());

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

                // Actuator: overview, topic detail
                assertThat(actuator.overview()).containsKeys("health", "topics", "nodes", "snapshots", "rateLimits");
                assertThat(actuator.topic("admin-demo")).containsKeys("stats", "deadLetters", "activeTasks");

                mvc.perform(delete("/varde/admin/rate-limits/admin-demo"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(true));

                mvc.perform(get("/varde/admin/concurrency/admin-demo")).andExpect(status().isNotFound());
                mvc.perform(put("/varde/admin/concurrency/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"perNode\": 6}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.perNode").value(6))
                    .andExpect(jsonPath("$.globalMax").value(nullValue()))
                    .andExpect(jsonPath("$.batchSize").value(nullValue()));
                mvc.perform(get("/varde/admin/concurrency/admin-demo")).andExpect(jsonPath("$.topic").value("admin-demo"));
                mvc.perform(put("/varde/admin/concurrency/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"perNode\": 8, \"globalMax\": 24, \"batchSize\": 12}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.perNode").value(8))
                    .andExpect(jsonPath("$.globalMax").value(24))
                    .andExpect(jsonPath("$.batchSize").value(12));
                mvc.perform(put("/varde/admin/concurrency/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"globalMax\": 15}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.perNode").value(nullValue()))
                    .andExpect(jsonPath("$.globalMax").value(15))
                    .andExpect(jsonPath("$.batchSize").value(nullValue()));
                mvc.perform(put("/varde/admin/concurrency/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"batchSize\": 5}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.perNode").value(nullValue()))
                    .andExpect(jsonPath("$.globalMax").value(nullValue()))
                    .andExpect(jsonPath("$.batchSize").value(5));
                mvc.perform(put("/varde/admin/concurrency/admin-demo")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                    .andExpect(status().isBadRequest());
                assertThat(actuator.action("admin-demo", "concurrency", null, null, 3, 12, 7, SecurityContext.NONE))
                    .extractingByKey("concurrency")
                    .satisfies(o -> {
                        ConcurrencyOverride ov = (ConcurrencyOverride) o;
                        assertThat(ov.perNode()).isEqualTo(3);
                        assertThat(ov.globalMax()).isEqualTo(12);
                        assertThat(ov.batchSize()).isEqualTo(7);
                    });
                mvc.perform(get("/varde/admin/concurrency"))
                    .andExpect(jsonPath("$[0].perNode").value(3))
                    .andExpect(jsonPath("$[0].globalMax").value(12))
                    .andExpect(jsonPath("$[0].batchSize").value(7));
                mvc.perform(delete("/varde/admin/concurrency/admin-demo")).andExpect(jsonPath("$.cleared").value(true));
                assertThat(actuator.action("admin-demo", "clear-concurrency", null, null, null, null, null, SecurityContext.NONE))
                    .containsEntry("cleared", false);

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

    static final TopicRef<String> BEAN_PARENT_HANDLER_TOPIC = TopicRef.of("bean-parent", String.class);
    static final class BeanParentHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BEAN_PARENT_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) {
            task.push(TaskDraft.of(BEAN_CHILD_HANDLER_TOPIC, task.identifier() + "-child", "child-payload"));
            return Decision.success();
        }
    }

    static final TopicRef<String> BEAN_CHILD_HANDLER_TOPIC = TopicRef.of("bean-child", String.class);
    static final class BeanChildHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BEAN_CHILD_HANDLER_TOPIC; }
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

    static final TopicRef<String> BEAN_BACKLOG_HANDLER_TOPIC = TopicRef.of("bean-backlog", String.class);
    static final class BeanBacklogHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BEAN_BACKLOG_HANDLER_TOPIC; }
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
                long parentId = varde.push(TaskDraft.of(BEAN_PARENT_HANDLER_TOPIC, "lin-1", "root-payload")).taskId();
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (admin.lineage(parentId).size() < 2 && System.nanoTime() < deadline) {
                    Thread.sleep(25);
                }
                List<TaskSummary> tree = admin.lineage(parentId);
                assertThat(tree).hasSize(2);
                long childId = tree.get(1).taskId();
                // Querying from child also returns the full tree
                assertThat(admin.lineage(childId)).extracting(TaskSummary::taskId)
                    .containsExactly(parentId, childId);

                mvc.perform(get("/varde/admin/tasks/" + childId + "/explain"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskId").value(childId))
                    .andExpect(jsonPath("$.reasons[0].message").isNotEmpty());
                mvc.perform(get("/varde/admin/tasks/999999999/explain")).andExpect(status().isNotFound());
                mvc.perform(get("/varde/admin/tasks/" + childId + "/lineage"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(2))
                    .andExpect(jsonPath("$[0].taskId").value(parentId))
                    .andExpect(jsonPath("$[1].parentId").value(parentId));

                // Pause backlogTopic and push 3 tasks to test dry-run count/preview AND health status
                admin.topic(BEAN_BACKLOG_HANDLER_TOPIC).pause();
                varde.push(TaskDraft.of(BEAN_BACKLOG_HANDLER_TOPIC, "b1", "1"));
                varde.push(TaskDraft.of(BEAN_BACKLOG_HANDLER_TOPIC, "b2", "2"));
                varde.push(TaskDraft.of(BEAN_BACKLOG_HANDLER_TOPIC, "b3", "3"));

                TaskSelector sel = TaskSelector.builder(BEAN_BACKLOG_HANDLER_TOPIC).limit(2).build();
                assertThat(admin.count(SelectorScope.QUEUE, sel)).isEqualTo(3);
                assertThat(admin.preview(SelectorScope.QUEUE, sel)).hasSize(2);

                mvc.perform(post("/varde/admin/topics/bean-backlog/dry-run")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"scope\":\"QUEUE\",\"limit\":2}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.count").value(3))
                    .andExpect(jsonPath("$.preview.length()").value(2));

                mvc.perform(get("/varde/admin/diagnose")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.node").isNotEmpty())
                    .andExpect(jsonPath("$.findings").isArray());
                try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
                    st.execute("UPDATE varde.run_queue SET run_at = run_at - interval '5 minutes'");
                }
                mvc.perform(get("/varde/admin/diagnose"))
                    .andExpect(jsonPath("$.findings[?(@.problem == 'TOPIC_PAUSED' && @.topic == 'bean-backlog')].advice").isNotEmpty());

                Map<String, Object> actDryRun = actuator.action(
                    "bean-backlog", "dry-run", 2, SelectorScope.QUEUE, null, null, null, SecurityContext.NONE);
                assertThat(actDryRun.get("count")).isEqualTo(3L);

                Health health = healthIndicator.health();
                assertThat(health.getStatus()).isEqualTo(Status.UP);
            });
    }

    static final TopicRef<String> DLQ_AUDIT_HANDLER_TOPIC = TopicRef.of("dlq-audit-demo", String.class);
    static final class DlqAuditHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return DLQ_AUDIT_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException("downstream failed for " + task.identifier()));
        }
    }

    @Test
    void rateLimitEndpointsSupportEtagIfMatchAndIfNoneMatch() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.dedicated-heartbeat-pool=false",
                "varde.mode=producer-only"
            )
            .run(ctx -> {
                try (var conn = ctx.getBean(DataSource.class).getConnection(); var st = conn.createStatement()) {
                    st.execute("INSERT INTO varde.topic (name) VALUES ('etag-topic') ON CONFLICT (name) DO NOTHING");
                }
                VardeRateLimitController rateLimitController = ctx.getBean(VardeRateLimitController.class);
                MockMvc mvc = MockMvcBuilders.standaloneSetup(rateLimitController).build();
                String url = "/varde/admin/rate-limits/etag-topic";

                // Absent -> 404; DELETE with If-Match fails with 412; DELETE without header stays 200 cleared=false
                mvc.perform(get(url))
                    .andExpect(status().isNotFound());
                mvc.perform(delete(url).header(HttpHeaders.IF_MATCH, "*"))
                    .andExpect(status().isPreconditionFailed());
                mvc.perform(delete(url))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(false));

                // Create-only with If-None-Match: * succeeds with ETag "1"; repeating returns 412
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_NONE_MATCH, "*")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":10,\"per\":\"PT1S\"}"))
                    .andExpect(status().isOk())
                    .andExpect(header().string(HttpHeaders.ETAG, "\"1\""))
                    .andExpect(jsonPath("$.revision").value(1));
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_NONE_MATCH, "*")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":20,\"per\":\"PT1S\"}"))
                    .andExpect(status().isPreconditionFailed());

                // GET returns ETag and honours If-None-Match (strong, weak, wildcard, mismatch)
                mvc.perform(get(url))
                    .andExpect(status().isOk())
                    .andExpect(header().string(HttpHeaders.ETAG, "\"1\""))
                    .andExpect(jsonPath("$.permits").value(10));
                mvc.perform(get(url).header(HttpHeaders.IF_NONE_MATCH, "\"1\""))
                    .andExpect(status().isNotModified())
                    .andExpect(header().string(HttpHeaders.ETAG, "\"1\""));
                mvc.perform(get(url).header(HttpHeaders.IF_NONE_MATCH, "W/\"1\""))
                    .andExpect(status().isNotModified())
                    .andExpect(header().string(HttpHeaders.ETAG, "\"1\""));
                mvc.perform(get(url).header(HttpHeaders.IF_NONE_MATCH, "\"99\""))
                    .andExpect(status().isOk())
                    .andExpect(header().string(HttpHeaders.ETAG, "\"1\""));

                // PUT with matching If-Match increments revision and updates ETag; weak/zero/stale return 412
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "\"1\"")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":30,\"per\":\"PT1S\"}"))
                    .andExpect(status().isOk())
                    .andExpect(header().string(HttpHeaders.ETAG, "\"2\""))
                    .andExpect(jsonPath("$.revision").value(2));
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "\"1\"")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\"}"))
                    .andExpect(status().isPreconditionFailed());
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "W/\"2\"")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\"}"))
                    .andExpect(status().isPreconditionFailed());
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "\"0\"")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\"}"))
                    .andExpect(status().isPreconditionFailed());

                // Malformed or conflicting precondition headers return 400; expectedRevision alone preserves 409
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "2")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\"}"))
                    .andExpect(status().isBadRequest());
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "\"2\"")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\",\"expectedRevision\":1}"))
                    .andExpect(status().isBadRequest());
                mvc.perform(put(url)
                        .header(HttpHeaders.IF_MATCH, "\"2\"")
                        .header(HttpHeaders.IF_NONE_MATCH, "*")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\"}"))
                    .andExpect(status().isBadRequest());
                mvc.perform(put(url)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"permits\":40,\"per\":\"PT1S\",\"expectedRevision\":1}"))
                    .andExpect(status().isConflict());

                // DELETE with stale If-Match returns 412; matching If-Match clears it; subsequent If-Match returns 412
                mvc.perform(delete(url).header(HttpHeaders.IF_MATCH, "\"1\""))
                    .andExpect(status().isPreconditionFailed());
                mvc.perform(delete(url).header(HttpHeaders.IF_MATCH, "\"2\""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(true));
                mvc.perform(delete(url).header(HttpHeaders.IF_MATCH, "\"2\""))
                    .andExpect(status().isPreconditionFailed());
            });
    }

    @Test
    void discardDeadLettersEndpointPersistsReasonAndActor() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withBean("dataSource", DataSource.class, () -> dataSource, bd -> bd.setDestroyMethodName(""))
            .withBean("dlqAuditHandler", DlqAuditHandler.class, DlqAuditHandler::new)
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.dedicated-heartbeat-pool=false"
            )
            .run(ctx -> {
                Varde varde = ctx.getBean(Varde.class);
                VardeAdmin admin = varde.admin();
                MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();

                try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
                    st.executeUpdate("DELETE FROM varde.task_outcome"); // of the other tests here, which run in any order
                }
                long id1 = varde.push(TaskDraft.of(DLQ_AUDIT_HANDLER_TOPIC, "inv-1", "p1")).taskId();
                long id2 = varde.push(TaskDraft.of(DLQ_AUDIT_HANDLER_TOPIC, "inv-2", "p2")).taskId();
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (admin.topic(DLQ_AUDIT_HANDLER_TOPIC).stats().deadLetter() < 2 && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                assertThat(admin.topic(DLQ_AUDIT_HANDLER_TOPIC).stats().deadLetter()).isEqualTo(2);

                mvc.perform(post("/varde/admin/topics/dlq-audit-demo/dead-letters/discard")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"taskIds\":[" + id1 + "],\"reason\":\"cancelled by customer\",\"discardedBy\":\"ops-1\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.discarded").value(1));

                mvc.perform(post("/varde/admin/topics/dlq-audit-demo/dead-letters/discard")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"identifier\":\"inv-2\",\"limit\":10,\"reason\":\"bulk cleanup\",\"discardedBy\":\"ops-2\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.discarded").value(1));

                mvc.perform(get("/varde/admin/tasks/" + id1))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.discardReason").value("cancelled by customer"))
                    .andExpect(jsonPath("$.discardedBy").value("ops-1"));

                mvc.perform(get("/varde/admin/tasks/" + id2))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.discardReason").value("bulk cleanup"))
                    .andExpect(jsonPath("$.discardedBy").value("ops-2"));

                assertThat(admin.topic(DLQ_AUDIT_HANDLER_TOPIC).recentOutcomes(10))
                    .anySatisfy(o -> {
                        assertThat(o.taskId()).isEqualTo(id2);
                        assertThat(o.discardReason()).isEqualTo("bulk cleanup");
                        assertThat(o.discardedBy()).isEqualTo("ops-2");
                    });
            });
    }

    @Test
    void decodeCheckAndReviveWithAnEditedPayload() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withBean("dataSource", DataSource.class, () -> dataSource, bd -> bd.setDestroyMethodName(""))
            .withBean("dlqAuditHandler", DlqAuditHandler.class, DlqAuditHandler::new)
            .withPropertyValues("varde.admin.enabled=true", "varde.dedicated-heartbeat-pool=false")
            .run(ctx -> {
                Varde varde = ctx.getBean(Varde.class);
                VardeAdmin admin = varde.admin();
                MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();

                long id = varde.push(TaskDraft.of(DLQ_AUDIT_HANDLER_TOPIC, "edit-1", "p1")).taskId();
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (admin.find(id).filter(t -> t.state().equals("dead_letter")).isEmpty() && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                DeadLetterTask dead = admin.topic(DLQ_AUDIT_HANDLER_TOPIC).deadLetters(0, 10).stream()
                    .filter(t -> t.taskId() == id).findFirst().orElseThrow();
                String edited = dead.contentType().equals("json") ? "\"edited\"" : "edited";

                mvc.perform(post("/varde/admin/topics/dlq-audit-demo/decode-check")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"scope\":\"DEAD_LETTER\",\"identifier\":\"edit-1\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].taskId").value(id))
                    .andExpect(jsonPath("$[0].error").doesNotExist());
                mvc.perform(post("/varde/admin/topics/nobody-runs-it/decode-check")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"scope\":\"QUEUE\"}"))
                    .andExpect(status().isConflict());
                mvc.perform(post("/varde/admin/topics/dlq-audit-demo/decode-check")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                    .andExpect(status().isBadRequest());

                String body = "{\"contentType\":\"" + dead.contentType() + "\",\"payload\":"
                    + tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(edited) + "}";
                mvc.perform(post("/varde/admin/dead-letters/" + id + "/revive-with-payload")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskId").isNumber());
                mvc.perform(post("/varde/admin/dead-letters/" + id + "/revive-with-payload")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isNotFound());
                assertThat(admin.history().ofTask(id, null, 5))
                    .anySatisfy(action -> assertThat(action.detail()).isEqualTo("with a new payload"));
            });
    }

    @Test
    void whoIsSignedInGoesIntoTheHistory() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withPropertyValues("varde.admin.enabled=true", "varde.dedicated-heartbeat-pool=false")
            .run(ctx -> {
                Principal kari = () -> "kari";
                MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();
                long task = ctx.getBean(Varde.class).push(TaskDraft.builder(BaseConfig.ADMIN_DEMO_HANDLER_TOPIC, "history")
                    .payload("x").delay(Duration.ofHours(1)).build()).taskId();
                mvc.perform(post("/varde/admin/topics/admin-demo/suspend").principal(kari)
                    .contentType(MediaType.APPLICATION_JSON).content("{\"taskIds\":[" + task + "],\"reason\":\"look at it\"}"))
                    .andExpect(jsonPath("$.suspended").value(1));
                mvc.perform(post("/varde/admin/topics/admin-demo/cancel")
                    .contentType(MediaType.APPLICATION_JSON).content("{\"taskIds\":[" + task + "]}"))
                    .andExpect(jsonPath("$.cancelled").value(1));
                act(ctx.getBean(VardeActuatorEndpoint.class), kari, "admin-demo", "pause");
                act(ctx.getBean(VardeActuatorEndpoint.class), null, "admin-demo", "resume");

                mvc.perform(get("/varde/admin/history?taskId=" + task))
                    .andExpect(jsonPath("$.length()").value(2))
                    .andExpect(jsonPath("$[0].kind").value("CANCEL"))
                    .andExpect(jsonPath("$[0].who").value(nullValue()))
                    .andExpect(jsonPath("$[1].kind").value("SUSPEND"))
                    .andExpect(jsonPath("$[1].who").value("kari"))
                    .andExpect(jsonPath("$[1].detail").value("look at it"))
                    .andExpect(jsonPath("$[1].tasks").value(1));
                mvc.perform(get("/varde/admin/history?topic=admin-demo&limit=2"))
                    .andExpect(jsonPath("$.length()").value(2))
                    .andExpect(jsonPath("$[0].kind").value("RESUME_TOPIC"))
                    .andExpect(jsonPath("$[0].who").value(nullValue()))
                    .andExpect(jsonPath("$[1].kind").value("PAUSE_TOPIC"))
                    .andExpect(jsonPath("$[1].who").value("kari"));
                mvc.perform(get("/varde/admin/history")).andExpect(jsonPath("$[0].topic").value("admin-demo"));
                mvc.perform(get("/varde/admin/history?topic=admin-demo&taskId=1")).andExpect(status().isBadRequest());
            });
    }

    @Test
    void keyedBatchEndpointsLookupCancelAndAudit() throws Exception {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
            .withUserConfiguration(BaseConfig.class)
            .withPropertyValues("varde.admin.enabled=true", "varde.dedicated-heartbeat-pool=false", "varde.mode=producer-only")
            .run(ctx -> {
                Varde varde = ctx.getBean(Varde.class);
                Principal kari = () -> "kari";
                MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();

                mvc.perform(get("/varde/admin/batches/by-key/missing-key")).andExpect(status().isNotFound());
                mvc.perform(get("/varde/admin/batches/by-key/   ")).andExpect(status().isBadRequest());

                long batchId = varde.batches().create("rest-keyed").key("order-batch-99").open();
                varde.push(TaskDraft.builder(BaseConfig.ADMIN_DEMO_HANDLER_TOPIC, "b-1").payload("x").batch(batchId).build());

                mvc.perform(get("/varde/admin/batches/by-key/order-batch-99"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.batchId").value(batchId))
                    .andExpect(jsonPath("$.name").value("rest-keyed"))
                    .andExpect(jsonPath("$.key").value("order-batch-99"))
                    .andExpect(jsonPath("$.state").value("OPEN"))
                    .andExpect(jsonPath("$.pending").value(1));

                mvc.perform(post("/varde/admin/batches/by-key/order-batch-99/cancel").principal(kari))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancelled").value(true));
                mvc.perform(post("/varde/admin/batches/by-key/order-batch-99/cancel").principal(kari))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cancelled").value(false));
                mvc.perform(get("/varde/admin/batches/by-key/order-batch-99"))
                    .andExpect(status().isNotFound());

                // Batch is still inspectable by id with its key preserved
                mvc.perform(get("/varde/admin/batches/" + batchId))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.key").value("order-batch-99"))
                    .andExpect(jsonPath("$.state").value("CANCELLED"));

                mvc.perform(get("/varde/admin/history"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].kind").value("CANCEL_BATCH"))
                    .andExpect(jsonPath("$[0].batchId").value(batchId))
                    .andExpect(jsonPath("$[0].who").value("kari"));
            });
    }

    /** Calls the endpoint as Actuator does, over HTTP and JMX. */
    private static void act(VardeActuatorEndpoint endpoint, @Nullable Principal user, String topic, String action) {
        Method method = Arrays.stream(VardeActuatorEndpoint.class.getMethods())
            .filter(m -> m.getName().equals("action")).findFirst().orElseThrow();
        new ReflectiveOperationInvoker(endpoint, new OperationMethod(method, OperationType.WRITE), (_, value) -> value)
            .invoke(new InvocationContext(new SecurityContext() {
                @Override
                public @Nullable Principal getPrincipal() {
                    return user;
                }

                @Override
                public boolean isUserInRole(String role) {
                    return false;
                }
            }, Map.of("topic", topic, "action", action)));
    }

    @Configuration
    static class BaseConfig {
        static final TopicRef<String> ADMIN_DEMO_HANDLER_TOPIC = TopicRef.of("admin-demo", String.class);
        static final class AdminDemoHandler implements TopicHandler<String> {
            @Override public TopicRef<String> topic() { return ADMIN_DEMO_HANDLER_TOPIC; }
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
