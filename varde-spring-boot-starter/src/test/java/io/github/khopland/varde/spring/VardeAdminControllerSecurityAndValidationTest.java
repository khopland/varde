package io.github.khopland.varde.spring;


import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.time.Instant;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Regression tests for {@link VardeAdminController}: prevents cross-topic IDOR on all 6
 * {@code /topics/{topic}/...} mutation endpoints and verifies HTTP 400 (not 500 NPE) on invalid inputs.
 */
class VardeAdminControllerSecurityAndValidationTest {

    static final TopicRef<String> ALPHA_HANDLER_TOPIC = TopicRef.of("sec.alpha", String.class);
    static final class AlphaHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return ALPHA_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException("alpha-dlq"));
        }
    }

    static final TopicRef<String> BETA_HANDLER_TOPIC = TopicRef.of("sec.beta", String.class);
    static final class BetaHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BETA_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException("beta-dlq"));
        }
    }

    @Test
    void topicScopedEndpointsRejectCrossTopicTaskIds() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(AlphaHandler.class, AlphaHandler::new)
                .withBean(BetaHandler.class, BetaHandler::new)
                .withPropertyValues(
                    "varde.admin.enabled=true",
                    "varde.dedicated-heartbeat-pool=false",
                    "varde.mode=producer-only"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    Varde varde = ctx.getBean(Varde.class);
                    VardeAdmin admin = varde.admin();
                    MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();

                    // 1. suspend & suspended/resume
                    long alphaReady = varde.push(TaskDraft.of(ALPHA_HANDLER_TOPIC, "a-ready", "p")).taskId();
                    long betaReady = varde.push(TaskDraft.of(BETA_HANDLER_TOPIC, "b-ready", "p")).taskId();

                    // Calling /topics/sec.alpha/suspend with beta's taskId must affect 0 tasks
                    mvc.perform(post("/varde/admin/topics/sec.alpha/suspend")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[" + betaReady + "],\"reason\":\"idor\"}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.suspended").value(0));
                    assertThat(admin.topic("sec.beta").stats().ready()).isEqualTo(1L);
                    assertThat(admin.topic("sec.beta").stats().suspended()).isZero();

                    // Suspend both via their own topics, then attempt cross-topic resume
                    admin.topic("sec.alpha").tasks(alphaReady).suspend("ok");
                    admin.topic("sec.beta").tasks(betaReady).suspend("ok");
                    mvc.perform(post("/varde/admin/topics/sec.alpha/suspended/resume")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[" + alphaReady + "," + betaReady + "]}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.resumed").value(1));
                    assertThat(admin.topic("sec.alpha").stats().ready()).isEqualTo(1L);
                    assertThat(admin.topic("sec.beta").stats().suspended()).isEqualTo(1L);

                    // 2. cancel
                    mvc.perform(post("/varde/admin/topics/sec.alpha/cancel")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[" + betaReady + "]}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.cancelled").value(0));
                    assertThat(admin.topic("sec.beta").stats().suspended()).isEqualTo(1L);

                    // 3. run-now
                    long alphaSched = varde.push(TaskDraft.builder(ALPHA_HANDLER_TOPIC, "a-sched")
                        .payload("p").delay(Duration.ofHours(1)).build()).taskId();
                    long betaSched = varde.push(TaskDraft.builder(BETA_HANDLER_TOPIC, "b-sched")
                        .payload("p").delay(Duration.ofHours(1)).build()).taskId();
                    mvc.perform(post("/varde/admin/topics/sec.alpha/run-now")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[" + alphaSched + "," + betaSched + "]}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.promoted").value(1));
                    assertThat(admin.topic("sec.beta").stats().scheduled()).isEqualTo(1L);
                });
        }
    }

    @Test
    void deadLetterReviveAndDiscardRejectCrossTopicTaskIds() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(AlphaHandler.class, AlphaHandler::new)
                .withBean(BetaHandler.class, BetaHandler::new)
                .withPropertyValues(
                    "varde.admin.enabled=true",
                    "varde.dedicated-heartbeat-pool=false"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    Varde varde = ctx.getBean(Varde.class);
                    VardeAdmin admin = varde.admin();
                    MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();

                    long alphaDl1 = varde.push(TaskDraft.of(ALPHA_HANDLER_TOPIC, "a-dl-1", "p")).taskId();
                    long betaDl1 = varde.push(TaskDraft.of(BETA_HANDLER_TOPIC, "b-dl-1", "p")).taskId();
                    long betaDl2 = varde.push(TaskDraft.of(BETA_HANDLER_TOPIC, "b-dl-2", "p")).taskId();

                    // Wait for all 3 to dead-letter
                    Instant deadline = Instant.now().plusSeconds(10);
                    while (admin.topic("sec.alpha").stats().deadLetter() < 1 || admin.topic("sec.beta").stats().deadLetter() < 2) {
                        assertThat(Instant.now()).isBefore(deadline);
                        Thread.sleep(20);
                    }
                    admin.topic("sec.alpha").pause();
                    admin.topic("sec.beta").pause();

                    // Cross-topic revive on /sec.alpha with beta's dead letter id -> 0 revived
                    mvc.perform(post("/varde/admin/topics/sec.alpha/dead-letters/revive")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[" + betaDl1 + "]}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.revived").value(0));
                    assertThat(admin.topic("sec.beta").stats().deadLetter()).isEqualTo(2L);

                    // Cross-topic discard on /sec.alpha with both alpha + beta ids -> only alpha discarded (1)
                    mvc.perform(post("/varde/admin/topics/sec.alpha/dead-letters/discard")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[" + alphaDl1 + "," + betaDl2 + "]}"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.discarded").value(1));
                    assertThat(admin.topic("sec.alpha").stats().deadLetter()).isZero();
                    assertThat(admin.topic("sec.beta").stats().deadLetter()).isEqualTo(2L);
                });
        }
    }

    @Test
    void invalidInputsReturnHttp400InsteadOf500Npe() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withPropertyValues(
                    "varde.admin.enabled=true",
                    "varde.dedicated-heartbeat-pool=false",
                    "varde.mode=producer-only"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    MockMvc mvc = MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build();

                    // reschedule with null runAt -> 400
                    mvc.perform(post("/varde/admin/topics/sec.alpha/reschedule")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"limit\":10}"))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.error").exists());

                    // taskIds containing null -> 400
                    mvc.perform(post("/varde/admin/topics/sec.alpha/cancel")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[null]}"))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.error").exists());

                    mvc.perform(post("/varde/admin/topics/sec.alpha/suspend")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"taskIds\":[1, null]}"))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.error").exists());

                    // pushRaw with null list element -> 400
                    mvc.perform(post("/varde/admin/topics/sec.alpha/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("[null]"))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.error").exists());

                    // pushRaw with null identifier -> 400
                    mvc.perform(post("/varde/admin/topics/sec.alpha/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("[{\"payload\":\"hi\"}]"))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.error").exists());

                    // pushRaw with null header value -> 400
                    mvc.perform(post("/varde/admin/topics/sec.alpha/tasks")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("[{\"identifier\":\"k1\",\"headers\":{\"a\":null}}]"))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.error").exists());

                    // Non-positive or oversized limit -> 400; max allowed limit -> 200
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/history?limit=0"))
                        .andExpect(status().isBadRequest());
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/topics/sec.alpha/dead-letters?limit=-5"))
                        .andExpect(status().isBadRequest());
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/batches?limit=0"))
                        .andExpect(status().isBadRequest());
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/tasks/1/lineage?limit=0"))
                        .andExpect(status().isBadRequest());
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/history?limit=501"))
                        .andExpect(status().isBadRequest());
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/tasks/1/lineage?limit=1001"))
                        .andExpect(status().isBadRequest());
                    mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/varde/admin/history?limit=500"))
                        .andExpect(status().isOk());

                    // Oversized taskIds and pushRaw batches -> 400
                    java.util.List<Long> tooManyIds = java.util.Collections.nCopies(io.github.khopland.varde.TaskSelector.MAX_LIMIT + 1, 1L);
                    assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> VardeAdminRequests.toLongArray(tooManyIds)))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("at most");
                    java.util.List<VardeAdminRequests.ManualTaskRequest> tooManyTasks = java.util.Collections.nCopies(
                        io.github.khopland.varde.TaskSelector.MAX_LIMIT + 1,
                        new VardeAdminRequests.ManualTaskRequest("k", null, null, null, null, null, null, null));
                    assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> VardeAdminRequests.toManualTasks(tooManyTasks)))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("At most");
                });
        }
    }

    @Test
    void anEmptyListOfTaskIdsTouchesNoTask() {
        withAlphaAndBeta((varde, mvc) -> {
            TopicStats before = pushOneReadyOneDelayedOneSuspended(varde);
            for (String action : new String[] {"dead-letters/revive", "dead-letters/discard", "suspend", "suspended/resume",
                "cancel", "run-now"}) {
                mvc.perform(post("/varde/admin/topics/sec.alpha/" + action)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"taskIds\":[]}"))
                    .andExpect(status().isOk());
            }
            mvc.perform(post("/varde/admin/topics/sec.alpha/reschedule")
                    .contentType(MediaType.APPLICATION_JSON).content("{\"taskIds\":[],\"runAt\":\"2100-01-01T00:00:00Z\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rescheduled").value(0));
            assertThat(varde.admin().topic("sec.alpha").stats()).isEqualTo(before);
        });
    }

    @Test
    void rescheduleMovesOnlyTheTasksItIsGiven() {
        withAlphaAndBeta((varde, mvc) -> {
            long moved = pushDelayed(varde, "moved");
            pushDelayed(varde, "left");
            mvc.perform(post("/varde/admin/topics/sec.alpha/reschedule")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("{\"taskIds\":[" + moved + "],\"runAt\":\"2100-01-01T00:00:00Z\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rescheduled").value(1));
            assertThat(varde.admin().topic("sec.alpha").queuedTasks(null, 0, 10))
                .filteredOn(task -> task.runAt().equals(Instant.parse("2100-01-01T00:00:00Z")))
                .extracting(QueuedTask::taskId).containsExactly(moved);
        });
    }

    private static long pushDelayed(Varde varde, String identifier) {
        return varde.push(TaskDraft.builder(ALPHA_HANDLER_TOPIC, identifier).payload("p").delay(Duration.ofHours(1)).build()).taskId();
    }

    private static TopicStats pushOneReadyOneDelayedOneSuspended(Varde varde) {
        varde.push(TaskDraft.of(ALPHA_HANDLER_TOPIC, "ready", "p"));
        pushDelayed(varde, "delayed");
        varde.admin().tasks(varde.push(TaskDraft.of(ALPHA_HANDLER_TOPIC, "suspended", "p")).taskId()).suspend("wait");
        return varde.admin().topic("sec.alpha").stats();
    }

    @FunctionalInterface
    private interface Check {
        void run(Varde varde, MockMvc mvc) throws Exception;
    }

    private static void withAlphaAndBeta(Check check) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(AlphaHandler.class, AlphaHandler::new)
                .withBean(BetaHandler.class, BetaHandler::new)
                .withPropertyValues("varde.admin.enabled=true", "varde.dedicated-heartbeat-pool=false",
                    "varde.mode=producer-only")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    check.run(ctx.getBean(Varde.class),
                        MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build());
                });
        }
    }
}
