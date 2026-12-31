package io.github.khopland.varde.ui;


import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** What an operator reads and does through the dashboard's API. */
final class UiOperationsTest {

    static final TopicRef<String> MAIL = TopicRef.of("uo-mail", String.class);

    static final TopicRef<String> NEWS = TopicRef.of("uo-news", String.class);

    static final TopicRef<String> DONE = TopicRef.of("uo-done", String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .topic(MAIL, UiOperationsTest::send)
        .topic(NEWS, UiOperationsTest::send));

    private static Decision send(Task<String> task) {
        return "bad".equals(task.payload())
            ? Decision.deadLetter(new IllegalStateException("no such address")) : Decision.success();
    }

    private VardeUiServer server;
    private UiClient client;

    @BeforeEach
    void open() {
        server = VardeUiServer.builder(ext.varde(), ext.dataSource()).port(0).authorizer(_ -> true).build();
        server.start();
        client = new UiClient(server);
    }

    @AfterEach
    void close() {
        client.close();
        server.close();
    }

    private String get(String path) throws Exception {
        return client.get("/api/" + path).body();
    }

    private String post(String path) throws Exception {
        return client.post("/api/" + path).body();
    }

    @Test
    void showsBatchesAndCancelsOne() throws Exception {
        long first = ext.varde().batches().create("import-1").open();
        long second = ext.varde().batches().create("import-2").key("imp-2").open();
        ext.varde().push(TaskDraft.builder(MAIL, "a").payload("ok").batch(second).build());

        assertThat(get("batches")).contains("import-1", "import-2", "\"key\":\"imp-2\"");
        assertThat(get("batches?before=" + second)).contains("import-1").doesNotContain("import-2");
        assertThat(get("batches/" + second)).contains("\"name\":\"import-2\"", "\"key\":\"imp-2\"", "\"pending\":1");
        assertThat(client.get("/api/batches/123456").statusCode()).isEqualTo(404);

        assertThat(post("batches/" + second + "/cancel")).isEqualTo("{\"cancelled\":true}");
        assertThat(post("batches/" + second + "/cancel")).as("again").isEqualTo("{\"cancelled\":false}");
        assertThat(get("batches?running=true")).contains("import-1").doesNotContain("import-2");
        assertThat(get("batches/" + first)).contains("\"pending\":0");
    }

    @Test
    void previewsAndChangesTheTasksThatAFilterFinds() throws Exception {
        for (String who : List.of("anna", "bo")) {
            ext.varde().push(MAIL, who, "bad");
        }
        ext.varde().push(MAIL, "carl", "ok");
        ext.tester().drain(MAIL);

        assertThat(get("topics/uo-mail/preview?errorContains=no+such+address")).startsWith("{\"count\":2");
        assertThat(get("topics/uo-mail/preview?errorContains=timeout")).startsWith("{\"count\":0");
        assertThat(get("topics/uo-mail/preview?scope=outcome&outcome=succeeded")).startsWith("{\"count\":1").contains("carl");
        String hourAgo = Instant.now().minus(Duration.ofHours(1)).toString();
        assertThat(get("topics/uo-mail/preview?scope=outcome&from=" + hourAgo)).startsWith("{\"count\":1");
        assertThat(get("topics/uo-mail/preview?scope=outcome&to=" + hourAgo)).startsWith("{\"count\":0");

        long waiting = ext.varde().push(MAIL, "dora", "ok").taskId();
        ext.varde().push(MAIL, "erik", "ok");
        assertThat(get("topics/uo-mail/preview?scope=queue&afterTaskId=" + waiting)).startsWith("{\"count\":1").contains("erik");
        assertThat(post("topics/uo-mail/tasks/cancel?identifier=dora")).isEqualTo("{\"cancelled\":1}");
        assertThat(get("topics/uo-mail/tasks")).contains("erik").doesNotContain("dora");
    }

    @Test
    void pausesAndResumesASchedule() throws Exception {
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO)) {
            scheduler.register(RecurringSchedule.fixedRate("night+shift", MAIL, "x", "ok", Duration.ofHours(1)));
            assertThat(post("schedules/night%2Bshift/pause")).isEqualTo("{\"paused\":true}");
            assertThat(scheduler.find("night+shift").orElseThrow().paused()).isTrue();
            assertThat(get("schedules")).contains("\"name\":\"night+shift\"", "\"paused\":true");
            assertThat(post("schedules/night%2Bshift/resume")).isEqualTo("{\"resumed\":true}");
            assertThat(scheduler.find("night+shift").orElseThrow().paused()).isFalse();
            assertThat(post("schedules/unknown/pause")).isEqualTo("{\"paused\":false}");
        }
    }

    /** The dashboard does it with SQL of its own, so it has to leave what the scheduler would. */
    @Test
    void runsAScheduleNowAlsoWhilePaused() throws Exception {
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset)) {
            scheduler.register(RecurringSchedule.fixedRate("night+shift", MAIL, "x", "ok", Duration.ofHours(1))
                .withHeaders(Map.of("tenant", "acme")));
            scheduler.pause("night+shift");
            Instant next = scheduler.find("night+shift").orElseThrow().nextFireAt();

            assertThat(post("schedules/night%2Bshift/run-now")).isEqualTo("{\"fired\":true}");
            var byDashboard = pushedTask();
            var after = scheduler.find("night+shift").orElseThrow();
            assertThat(after.nextFireAt()).isEqualTo(next);
            assertThat(after.paused()).isTrue();
            assertThat(byDashboard).containsEntry("scheduled_for", after.lastFiredAt().toString());

            assertThat(scheduler.triggerNow("night+shift")).isTrue();
            var byScheduler = pushedTask();
            byDashboard.remove("scheduled_for");
            byScheduler.remove("scheduled_for");
            assertThat(byDashboard).isEqualTo(byScheduler).containsEntry("payload", "ok");
            assertThat(post("schedules/unknown/run-now")).isEqualTo("{\"fired\":false}");
        }
    }

    /** The one queued task, which it removes. */
    private Map<String, String> pushedTask() throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 DELETE FROM varde.run_queue
                 RETURNING identifier, content_type, convert_from(payload, 'UTF8') AS payload, headers::text AS headers,
                           coalescable::text AS coalescable, system_meta ->> 'scheduled_for' AS scheduled_for
                 """)) {
            assertThat(rs.next()).isTrue();
            Map<String, String> row = new HashMap<>();
            for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                row.put(rs.getMetaData().getColumnName(i), rs.getString(i));
            }
            assertThat(rs.next()).isFalse();
            return row;
        }
    }

    @Test
    void changesTheConcurrency() throws Exception {
        assertThat(client.post("/api/topics/uo-mail/concurrency").statusCode()).isEqualTo(400);
        assertThat(client.post("/api/topics/uo-mail/concurrency?perNode=many").statusCode()).isEqualTo(400);
        assertThat(client.post("/api/topics/uo-mail/concurrency?batchSize=bad").statusCode()).isEqualTo(400);
        assertThat(post("topics/uo-mail/concurrency?perNode=4")).contains("\"perNode\":4", "\"globalMax\":null", "\"batchSize\":null");
        assertThat(get("concurrencies")).contains("\"topic\":\"uo-mail\"", "\"perNode\":4");
        assertThat(post("topics/uo-mail/concurrency?perNode=6&globalMax=24&batchSize=12"))
            .contains("\"perNode\":6", "\"globalMax\":24", "\"batchSize\":12");
        assertThat(post("topics/uo-mail/concurrency?globalMax=18"))
            .contains("\"perNode\":null", "\"globalMax\":18", "\"batchSize\":null");
        assertThat(post("topics/uo-mail/concurrency/clear")).isEqualTo("{\"cleared\":true}");
        assertThat(get("concurrencies")).isEqualTo("[]");
    }

    @Test
    void aRateLimitNeedsItsNumbers() throws Exception {
        assertThat(client.post("/api/topics/uo-mail/rate-limit?permits=5").statusCode()).isEqualTo(400);
        assertThat(client.post("/api/topics/uo-mail/rate-limit?permits=5&perMs=" + Long.MAX_VALUE).statusCode()).isEqualTo(400);
        assertThat(post("topics/uo-mail/rate-limit?permits=5&perMs=1000")).contains("\"permits\":5", "\"burst\":5");
        assertThat(post("topics/uo-mail/rate-limit/clear")).isEqualTo("{\"cleared\":true}");
    }

    @Test
    void showsAPayloadOnlyIfItIsText() throws Exception {
        assertThat(get("tasks/" + raw("application/json", "{\"a\":1}".getBytes(StandardCharsets.UTF_8))))
            .contains("{\\\"a\\\":1}");
        assertThat(get("tasks/" + raw("application/x-own", "plain".getBytes(StandardCharsets.UTF_8)))).contains("\"plain\"");
        assertThat(get("tasks/" + raw("application/x-own", new byte[] {1, 0, 2})))
            .contains("<binary 3 bytes>", "\"payloadBinary\":true");
        // Not text whatever it is called: editing what it looks like as text would store something else
        assertThat(get("tasks/" + raw("json+gzip", new byte[] {31, -117, 8})))
            .contains("<binary 3 bytes>", "\"payloadBinary\":true");
        // The preview ends in the middle of the last character
        assertThat(get("tasks/" + raw("json", ("x" + "å".repeat(40_000)).getBytes(StandardCharsets.UTF_8))))
            .contains("ååå", "\"payloadTruncated\":true", "\"payloadBinary\":false");
        assertThat(get("tasks/" + raw("application/json", new byte[0]))).contains("\"payloadText\":\"\"");
    }

    private long raw(String contentType, byte[] payload) {
        return ext.varde().admin().topic(DONE).pushRaw(
            ManualTask.builder("raw").contentType(contentType).payload(payload).build());
    }

    @Test
    void bulkActionsOnDeadLettersTouchOnlyWhatThePreviewCounts() throws Exception {
        ext.varde().push(TaskDraft.of(MAIL, "a", "bad"));
        ext.tester().drain(MAIL);

        assertThat(get("topics/uo-mail/preview?scope=dead_letter&errorContains=other")).contains("\"count\":0");
        assertThat(post("topics/uo-mail/dead-letters/discard?errorContains=other")).contains("\"discarded\":0");
        assertThat(post("topics/uo-mail/dead-letters/revive?errorContains=other")).contains("\"revived\":0");
        assertThat(post("topics/uo-mail/dead-letters/discard?errorContains=no%20such")).contains("\"discarded\":1");
    }

    @Test
    void listsWhatFinishedLastInAllTopics() throws Exception {
        ext.varde().push(TaskDraft.of(MAIL, "a", "bad"));
        ext.varde().push(TaskDraft.of(MAIL, "b", "good"));
        ext.tester().drain(MAIL);
        ext.varde().push(TaskDraft.of(NEWS, "c", "bad"));
        ext.tester().drain(NEWS);

        assertThat(identifiers(get("finished"))).containsExactly("c", "a");
        assertThat(identifiers(get("finished?outcome=dead_letter&limit=1"))).containsExactly("c");
        assertThat(identifiers(get("finished?outcome=SUCCEEDED,FILTERED"))).containsExactly("b");
        assertThat(get("finished")).contains("\"topic\":\"uo-news\",\"outcome\":\"DEAD_LETTER\"", "no such address");
        assertThat(client.get("/api/finished?outcome=nonsense").statusCode()).isEqualTo(400);
    }

    @Test
    void listsTheOldestQueuedTasksOfAllTopics() throws Exception {
        ext.varde().push(TaskDraft.of(NEWS, "a", "x"));
        ext.varde().push(TaskDraft.of(MAIL, "b", "x"));
        ext.varde().push(TaskDraft.builder(NEWS, "c").payload("x").delay(Duration.ofHours(1)).build());

        assertThat(identifiers(get("tasks"))).containsExactly("a", "b", "c");
        assertThat(identifiers(get("tasks?limit=2"))).containsExactly("a", "b");
        assertThat(identifiers(get("tasks?state=scheduled"))).containsExactly("c");
        assertThat(get("tasks?state=scheduled")).contains("\"topic\":\"uo-news\"");
        assertThat(get("tasks?state=active")).isEqualTo("[]");
        assertThat(client.get("/api/tasks?state=nonsense").statusCode()).isEqualTo(400);
    }

    private static List<String> identifiers(String json) {
        return Pattern.compile("\"identifier\":\"([^\"]*)\"").matcher(json).results().map(match -> match.group(1)).toList();
    }
}
