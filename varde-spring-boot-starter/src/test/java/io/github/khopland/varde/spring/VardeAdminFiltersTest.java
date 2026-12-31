package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.TopicStats;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;

/**
 * Every filter that a request to {@link VardeAdminController} may carry picks the tasks it says. One that was dropped on the
 * way would pick too many, and the request may be one that discards them.
 */
class VardeAdminFiltersTest {

    static final TopicRef<String> FILTERS_HANDLER_TOPIC = TopicRef.of("filters", String.class);
    static final class FiltersHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return FILTERS_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none())
                .retention(Retention.allOutcomes(Duration.ofDays(3650)));
        }

        @Override
        public Decision handle(Task<String> task) {
            return switch (task.identifier()) {
                case "no-stock" -> Decision.deadLetter(new IllegalStateException("nothing in stock"));
                case "no-customer" -> Decision.deadLetter(new IllegalStateException("no such customer"));
                case "not-ours" -> Decision.filtered("another system does it");
                default -> Decision.success();
            };
        }
    }

    /** The admin API over HTTP. Requests are JSON with single quotes. */
    record Api(MockMvc mvc, Varde varde, VardeScheduler scheduler, JdbcTemplate jdbc) {

        MockHttpServletResponse send(HttpMethod method, String path, String body) throws Exception {
            var request = request(method, "/varde/admin" + path);
            if (!body.isEmpty()) {
                request.contentType(MediaType.APPLICATION_JSON).content(body.replace('\'', '"'));
            }
            return mvc.perform(request).andReturn().getResponse();
        }

        <T> T read(HttpMethod method, String path, String body, String jsonPath) throws Exception {
            MockHttpServletResponse response = send(method, path, body);
            String answer = response.getContentAsString(StandardCharsets.UTF_8);
            assertThat(response.getStatus()).as("%s %s: %s", path, body, answer).isEqualTo(200);
            return JsonPath.read(answer, jsonPath);
        }

        <T> T get(String path, String jsonPath) throws Exception {
            return read(HttpMethod.GET, path, "", jsonPath);
        }

        <T> T post(String path, String body, String jsonPath) throws Exception {
            return read(HttpMethod.POST, "/topics/filters" + path, body, jsonPath);
        }

        List<String> query(String body) throws Exception {
            return post("/query", body, "$[*].identifier");
        }

        TopicStats stats() {
            return varde.admin().topic("filters").stats();
        }
    }

    interface Body {
        void run(Api api) throws Exception;
    }

    private static void withApi(Body body) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeRecurringAutoConfiguration.class,
                    VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(FiltersHandler.class, FiltersHandler::new)
                .withPropertyValues("varde.admin.enabled=true", "varde.dedicated-heartbeat-pool=false")
                .run(ctx -> body.run(new Api(MockMvcBuilders.standaloneSetup(
                        ctx.getBean(VardeAdminController.class), ctx.getBean(VardeScheduleController.class)).build(),
                    ctx.getBean(Varde.class), ctx.getBean(VardeScheduler.class), new JdbcTemplate(db.dataSource()))));
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    /** Three tasks that wait: a and c until next year, b until someone resumes it. */
    private static List<Integer> pushWaiting(Api api) throws Exception {
        List<Integer> ids = api.post("/tasks", """
            [{'identifier':'a','payload':'\\'1\\'','headers':{'tenant':'north'},'runAt':'2099-01-01T00:00:00Z'},
             {'identifier':'b','payload':'\\'2\\'','headers':{'tenant':'south'},'suspended':true,'suspendReason':'ask first'},
             {'identifier':'c','payload':'\\'3\\'','headers':{'tenant':'north'},'runAt':'2099-01-01T00:00:00Z',
              'contentType':'json','insertion':'APPEND'}]""".replace("\\'", "\\\""), "$.taskIds");
        for (int i = 0; i < ids.size(); i++) {
            api.jdbc.update("UPDATE varde.run_queue SET created_at = ?::timestamptz WHERE task_id = ?",
                "2026-0" + (i + 1) + "-01T00:00:00Z", ids.get(i));
        }
        return ids;
    }

    @Test
    void filtersPickTasksInTheQueue() {
        withApi(api -> {
            List<Integer> ids = pushWaiting(api);

            assertThat(api.query("{'scope':'QUEUE'}")).containsExactly("a", "b", "c");
            assertThat(api.query("{'scope':'QUEUE','descending':true}")).containsExactly("c", "b", "a");
            assertThat(api.query("{'scope':'QUEUE','limit':2}")).containsExactly("a", "b");
            assertThat(api.query("{'scope':'QUEUE','identifier':'b'}")).containsExactly("b");
            assertThat(api.query("{'scope':'QUEUE','state':'SUSPENDED'}")).containsExactly("b");
            assertThat(api.query("{'scope':'QUEUE','headers':{'tenant':'north'}}")).containsExactly("a", "c");
            assertThat(api.query("{'scope':'QUEUE','createdAfter':'2026-02-01T00:00:00Z'}")).containsExactly("b", "c");
            assertThat(api.query("{'scope':'QUEUE','createdBefore':'2026-02-01T00:00:00Z'}")).containsExactly("a");
            assertThat(api.query("{'scope':'QUEUE','afterTaskId':" + ids.get(0) + "}")).containsExactly("b", "c");
            assertThat(api.query("{'scope':'QUEUE','beforeTaskId':" + ids.get(2) + "}")).containsExactly("a", "b");
            assertThat(api.query("{'scope':'QUEUE','afterTaskId':0,'beforeTaskId':0,'headers':{}}")).hasSize(3);

            assertThat(api.<Integer>post("/dry-run", "{'scope':'QUEUE','headers':{'tenant':'north'},'limit':1}", "$.count"))
                .isEqualTo(2);
            assertThat(api.<List<String>>get("/topics/filters/suspended", "$[*].identifier")).containsExactly("b");
            assertThat(api.<Integer>get("/topics/filters/stats", "$.suspended")).isEqualTo(1);
            assertThat(api.<List<Object>>get("/topics/filters/active", "$")).isEmpty();
        });
    }

    @Test
    void aBulkActionTouchesOnlyWhatItsFiltersPick() {
        withApi(api -> {
            pushWaiting(api);
            api.varde.admin().topic("filters").pause();

            assertThat(api.<Integer>post("/suspend", "{'headers':{'tenant':'north'},'reason':'stock count'}", "$.suspended"))
                .isEqualTo(2);
            assertThat(api.<Integer>post("/suspended/resume", "{'identifier':'a'}", "$.resumed")).isEqualTo(1);
            assertThat(api.query("{'scope':'QUEUE','state':'SUSPENDED'}")).containsExactly("b", "c");

            assertThat(api.<Integer>post("/reschedule", "{'runAt':'2098-01-01T00:00:00Z','headers':{'tenant':'south'}}",
                "$.rescheduled")).as("b is suspended, so it has no time to change").isZero();
            assertThat(api.<Integer>post("/cancel", "{'createdBefore':'2026-02-15T00:00:00Z','limit':1}", "$.cancelled"))
                .isEqualTo(1);
            assertThat(api.<Integer>post("/cancel", "", "$.cancelled")).as("Without a body: every task").isEqualTo(2);
            assertThat(api.stats().suspended() + api.stats().scheduled() + api.stats().ready()).isZero();
        });
    }

    /** An action that ignored a filter would act on more tasks than it was asked to. */
    @Test
    void anActionOnTheQueueRefusesTheFiltersOfDeadLetters() {
        withApi(api -> {
            pushWaiting(api);
            for (String action : List.of("cancel", "run-now", "suspend", "suspended/resume", "reschedule")) {
                for (String filter : List.of("'errorContains':'x'", "'errorSignature':'x'", "'deadAfter':'2020-01-01T00:00:00Z'",
                    "'deadBefore':'2099-01-01T00:00:00Z'")) {
                    if (action.equals("suspended/resume") && filter.startsWith("'errorContains'")) {
                        continue; // looks for it in the reason
                    }
                    assertThat(api.send(HttpMethod.POST, "/topics/filters/" + action,
                        "{'runAt':'2098-01-01T00:00:00Z'," + filter + "}").getStatus()).as("%s with %s", action, filter).isEqualTo(400);
                }
            }
            assertThat(api.stats().suspended()).isEqualTo(1);
            assertThat(api.jdbc.queryForObject("SELECT count(*) FROM varde.run_queue WHERE run_at = '2099-01-01T00:00:00Z'",
                Integer.class)).isEqualTo(2);
        });
    }

    @Test
    void aTaskIsRescheduledAndRunByItsFilters() {
        withApi(api -> {
            for (String identifier : List.of("first", "second")) {
                api.varde.push(TaskDraft.builder(FILTERS_HANDLER_TOPIC, identifier).payload("p").delay(Duration.ofDays(1)).build());
            }
            assertThat(api.<Integer>post("/reschedule", "{'runAt':'2000-01-01T00:00:00Z','identifier':'first','limit':5}",
                "$.rescheduled")).isEqualTo(1);
            await(() -> api.stats().scheduled() == 1);
            assertThat(api.<Integer>post("/run-now", "", "$.promoted")).isEqualTo(1);
            await(() -> api.stats().scheduled() + api.stats().ready() + api.stats().active() == 0);
            assertThat(api.query("{'scope':'OUTCOME'}")).containsExactlyInAnyOrder("first", "second");
        });
    }

    @Test
    void filtersPickFinishedTasks() {
        withApi(api -> {
            List<String> identifiers = List.of("done", "not-ours", "no-stock", "no-customer");
            for (String identifier : identifiers) {
                api.varde.push(TaskDraft.of(FILTERS_HANDLER_TOPIC, identifier, "p"));
            }
            await(() -> api.jdbc.queryForObject("SELECT count(*) FROM varde.task_outcome", Integer.class) == 4);
            api.varde.admin().topic("filters").pause();
            for (int i = 0; i < identifiers.size(); i++) {
                api.jdbc.update("UPDATE varde.task_outcome SET completed_at = ?::timestamptz WHERE identifier = ?",
                    "2026-0" + (i + 1) + "-01T00:00:00Z", identifiers.get(i));
            }

            assertThat(api.query("{'scope':'OUTCOME'}")).containsExactlyInAnyOrder("done", "not-ours");
            assertThat(api.query("{'scope':'OUTCOME','outcome':'FILTERED'}")).containsExactly("not-ours");
            assertThat(api.query("{'scope':'OUTCOME','completedAfter':'2026-01-15T00:00:00Z'}")).containsExactly("not-ours");
            assertThat(api.query("{'scope':'OUTCOME','completedBefore':'2026-01-15T00:00:00Z'}")).containsExactly("done");
            assertThat(api.query("{'scope':'DEAD_LETTER','errorContains':'customer'}")).containsExactly("no-customer");
            assertThat(api.query("{'scope':'DEAD_LETTER','deadAfter':'2026-03-15T00:00:00Z'}")).containsExactly("no-customer");
            assertThat(api.query("{'scope':'DEAD_LETTER','deadBefore':'2026-03-15T00:00:00Z'}")).containsExactly("no-stock");
            assertThat(api.send(HttpMethod.POST, "/topics/filters/query", "{'scope':'QUEUE','outcome':'FILTERED'}").getStatus())
                .as("A filter that means nothing there is refused, not left out").isEqualTo(400);

            assertThat(api.<List<String>>get("/topics/filters/dead-letters", "$[*].identifier")).hasSize(2);
            assertThat(api.<Integer>post("/dead-letters/revive", "{'errorContains':'stock'}", "$.revived")).isEqualTo(1);
            assertThat(api.<List<String>>get("/topics/filters/dead-letters", "$[*].identifier")).containsExactly("no-customer");
            assertThat(api.<Integer>post("/dead-letters/discard", "", "$.discarded")).isEqualTo(1);
            assertThat(api.stats().deadLetter()).isZero();
        });
    }

    @Test
    void deadLettersAreRevivedByWhatWentWrongAndAtARate() {
        withApi(api -> {
            for (String identifier : List.of("no-stock", "no-customer", "no-customer")) {
                api.varde.push(TaskDraft.of(FILTERS_HANDLER_TOPIC, identifier, "p"));
            }
            await(() -> api.stats().deadLetter() == 3);
            api.varde.admin().topic("filters").pause();
            // The handler makes both kinds on lines of the same method, which would be one group
            api.jdbc.update("UPDATE varde.task_outcome SET error_signature = 'Missing @ Customers' WHERE identifier = 'no-customer'");

            assertThat(api.<List<String>>get("/topics/filters/dead-letters/groups", "$[*].signature")).hasSize(2)
                .first().isEqualTo("Missing @ Customers");
            assertThat(api.<List<Integer>>get("/topics/filters/dead-letters/groups?limit=1", "$[*].count")).containsExactly(2);
            assertThat(api.send(HttpMethod.GET, "/topics/filters/dead-letters/groups?limit=0", "").getStatus()).isEqualTo(400);

            String signature = "'errorSignature':'Missing @ Customers'";
            assertThat(api.query("{'scope':'DEAD_LETTER'," + signature + "}")).containsExactly("no-customer", "no-customer");
            assertThat(api.<Integer>post("/dry-run", "{'scope':'DEAD_LETTER'," + signature + "}", "$.count")).isEqualTo(2);
            assertThat(api.<Integer>post("/dead-letters/discard", "{'deadBefore':'2000-01-01T00:00:00Z'}", "$.discarded")).isZero();
            assertThat(api.<Integer>post("/dead-letters/revive", "{'deadAfter':'2099-01-01T00:00:00Z'}", "$.revived")).isZero();
            for (String pace : List.of("'burst':2", "'startAt':'2099-01-01T00:00:00Z'")) {
                MockHttpServletResponse refused = api.send(HttpMethod.POST, "/topics/filters/dead-letters/revive", "{" + pace + "}");
                assertThat(refused.getStatus()).as(pace).isEqualTo(400);
                assertThat(refused.getContentAsString()).contains("needs a ratePerSecond");
            }

            String next = api.post("/dead-letters/revive",
                "{" + signature + ",'ratePerSecond':0.5,'startAt':'2099-01-01T00:00:00Z'}", "$.nextRunAt");
            assertThat(next).isEqualTo("2099-01-01T00:00:04Z");
            assertThat(api.jdbc.queryForList("SELECT run_at = '2099-01-01T00:00:00Z' FROM varde.run_queue ORDER BY run_at", Boolean.class))
                .containsExactly(true, false);
            assertThat(api.<Integer>post("/dead-letters/discard", "{" + signature + "}", "$.discarded")).isZero();
            assertThat(api.stats().deadLetter()).isEqualTo(1);
        });
    }

    @Test
    void showsTheAttemptsOfATaskAndExportsIt() {
        withApi(api -> {
            long id = api.varde.push(TaskDraft.builder(FILTERS_HANDLER_TOPIC, "no-stock").payload("secret")
                .header("authorization", "token").header("tenant", "north").build()).taskId();
            await(() -> api.stats().deadLetter() == 1);

            assertThat(api.<List<String>>get("/tasks/" + id + "/attempts", "$[*].kind")).containsExactly("DEAD_LETTER");
            assertThat(api.<String>get("/tasks/" + id + "/attempts", "$[0].trace")).contains("nothing in stock");
            assertThat(api.<List<Object>>get("/tasks/999/attempts", "$")).isEmpty();

            TaskExport all = TaskExport.fromJson(api.send(HttpMethod.GET, "/tasks/" + id + "/export", "").getContentAsString());
            assertThat(all.taskId()).isEqualTo(id);
            assertThat(new String(all.payloadBytes(), StandardCharsets.UTF_8)).contains("secret");
            assertThat(all.headers()).containsEntry("authorization", "token");
            TaskExport some = TaskExport.fromJson(api.send(HttpMethod.GET, "/tasks/" + id
                + "/export?omitPayload=true&redactHeaders=authorization,other&omitTraces=true", "").getContentAsString());
            assertThat(some.payload()).isNull();
            assertThat(some.headers()).containsEntry("authorization", "[REDACTED]").containsEntry("tenant", "north");
            assertThat(some.redactions().tracesOmitted()).isTrue();
            assertThat(api.send(HttpMethod.GET, "/tasks/999/export", "").getStatus()).isEqualTo(404);
        });
    }

    @Test
    void deletesATopicThatNothingUses() {
        withApi(api -> {
            api.jdbc.update("INSERT INTO varde.topic (name) VALUES ('retired')");
            assertThat(api.<String>read(HttpMethod.DELETE, "/topics/retired", "", "$.topic")).isEqualTo("retired");
            assertThat(api.send(HttpMethod.DELETE, "/topics/retired", "").getStatus()).isEqualTo(404);
            MockHttpServletResponse inUse = api.send(HttpMethod.DELETE, "/topics/filters", "");
            assertThat(inUse.getStatus()).isEqualTo(409);
            assertThat(inUse.getContentAsString()).contains("filters");
            assertThat(api.<List<String>>get("/topics", "$[*].name")).containsExactly("filters");
        });
    }

    @Test
    void pausesResumesAndRunsASchedule() {
        withApi(api -> {
            VardeScheduler scheduler = api.scheduler;
            scheduler.register(RecurringSchedule.fixedRate("nightly", FILTERS_HANDLER_TOPIC, "report", "p", Duration.ofDays(1)));

            assertThat(api.<List<String>>get("/schedules", "$[*].name")).containsExactly("nightly");
            assertThat(api.<String>get("/schedules/nightly", "$.topicName")).isEqualTo("filters");
            assertThat(api.send(HttpMethod.GET, "/schedules/other", "").getStatus()).isEqualTo(404);
            assertThat(api.<Boolean>read(HttpMethod.POST, "/schedules/nightly/pause", "", "$.paused")).isTrue();
            assertThat(api.<Boolean>read(HttpMethod.POST, "/schedules/nightly/pause", "", "$.paused")).as("again").isFalse();
            assertThat(api.<Boolean>get("/schedules/nightly", "$.paused")).isTrue();
            assertThat(api.<Boolean>read(HttpMethod.POST, "/schedules/nightly/run-now", "", "$.fired")).isTrue();
            await(() -> api.jdbc.queryForObject("SELECT count(*) FROM varde.task_outcome", Integer.class) == 1);
            assertThat(api.<Boolean>read(HttpMethod.POST, "/schedules/nightly/resume", "", "$.resumed")).isTrue();
            assertThat(api.<Boolean>read(HttpMethod.POST, "/schedules/other/run-now", "", "$.fired")).isFalse();
        });
    }

    @Test
    void showsBatchesNodesAndHealth() {
        withApi(api -> {
            long batch = api.varde.batches().create("import").open();
            assertThat(api.<List<Integer>>get("/batches", "$[*].batchId")).containsExactly((int) batch);
            assertThat(api.<Integer>get("/batches/" + batch, "$.batchId")).isEqualTo((int) batch);
            assertThat(api.send(HttpMethod.GET, "/batches/999", "").getStatus()).isEqualTo(404);
            assertThat(api.<Boolean>read(HttpMethod.POST, "/batches/999/cancel", "", "$.cancelled")).isFalse();
            assertThat(api.<List<Object>>get("/nodes", "$")).hasSize(1);
            assertThat(api.<String>get("/health", "$.status")).isEqualTo("UP");
            assertThat(api.<List<String>>get("/index-stats", "$[*].name")).contains("run_queue_pkey");
            assertThat(api.<List<String>>get("/snapshots", "$[*].topic")).containsExactly("filters");
        });
    }

    @Test
    void refusesARequestThatLeavesOutWhatItNeeds() {
        withApi(api -> {
            for (String[] request : new String[][] {
                {"/topics/filters/tasks", "[]"},
                {"/topics/filters/tasks", "[{'identifier':' '}]"},
                {"/topics/filters/query", "{}"},
                {"/topics/filters/dry-run", "{'limit':3}"}
            }) {
                assertThat(api.send(HttpMethod.POST, request[0], request[1]).getStatus()).as(request[0]).isEqualTo(400);
            }
        });
    }
}
