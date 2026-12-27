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
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.TopicStats;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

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
    record Api(MockMvc mvc, Varde varde, JdbcTemplate jdbc) {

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
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(FiltersHandler.class, FiltersHandler::new)
                .withPropertyValues("varde.admin.enabled=true", "varde.dedicated-heartbeat-pool=false")
                .run(ctx -> body.run(new Api(MockMvcBuilders.standaloneSetup(ctx.getBean(VardeAdminController.class)).build(),
                    ctx.getBean(Varde.class), new JdbcTemplate(db.dataSource()))));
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
    void showsBatchesNodesAndHealth() {
        withApi(api -> {
            long batch = api.varde.batches().create("import").open();
            assertThat(api.<List<Integer>>get("/batches", "$[*].batchId")).containsExactly((int) batch);
            assertThat(api.<Integer>get("/batches/" + batch, "$.batchId")).isEqualTo((int) batch);
            assertThat(api.send(HttpMethod.GET, "/batches/999", "").getStatus()).isEqualTo(404);
            assertThat(api.<Boolean>read(HttpMethod.POST, "/batches/999/cancel", "", "$.cancelled")).isFalse();
            assertThat(api.<List<Object>>get("/nodes", "$")).hasSize(1);
            assertThat(api.<String>get("/health", "$.status")).isEqualTo("UP");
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
