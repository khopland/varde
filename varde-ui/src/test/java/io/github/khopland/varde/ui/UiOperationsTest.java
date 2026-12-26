package io.github.khopland.varde.ui;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** What an operator reads and does through the dashboard's API. */
final class UiOperationsTest {

    @VardeName("uo-mail")
    interface Mail extends TopicHandler<String> {}

    @VardeName("uo-done")
    interface Done extends TopicSpec<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((Mail) task -> "bad".equals(task.payload())
            ? Decision.deadLetter(new IllegalStateException("no such address")) : Decision.success()));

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
        long second = ext.varde().batches().create("import-2").open();
        ext.varde().push(TaskDraft.builder(Mail.class, "a").payload("ok").batch(second).build());

        assertThat(get("batches")).contains("import-1", "import-2");
        assertThat(get("batches?before=" + second)).contains("import-1").doesNotContain("import-2");
        assertThat(get("batches/" + second)).contains("\"name\":\"import-2\"", "\"pending\":1");
        assertThat(client.get("/api/batches/123456").statusCode()).isEqualTo(404);

        assertThat(post("batches/" + second + "/cancel")).isEqualTo("{\"cancelled\":true}");
        assertThat(post("batches/" + second + "/cancel")).as("again").isEqualTo("{\"cancelled\":false}");
        assertThat(get("batches?running=true")).contains("import-1").doesNotContain("import-2");
        assertThat(get("batches/" + first)).contains("\"pending\":0");
    }

    @Test
    void previewsAndChangesTheTasksThatAFilterFinds() throws Exception {
        for (String who : List.of("anna", "bo")) {
            ext.varde().push(Mail.class, who, "bad");
        }
        ext.varde().push(Mail.class, "carl", "ok");
        ext.tester().drain(Mail.class);

        assertThat(get("topics/uo-mail/preview?errorContains=no+such+address")).startsWith("{\"count\":2");
        assertThat(get("topics/uo-mail/preview?errorContains=timeout")).startsWith("{\"count\":0");
        assertThat(get("topics/uo-mail/preview?scope=outcome&outcome=succeeded")).startsWith("{\"count\":1").contains("carl");
        String hourAgo = Instant.now().minus(Duration.ofHours(1)).toString();
        assertThat(get("topics/uo-mail/preview?scope=outcome&from=" + hourAgo)).startsWith("{\"count\":1");
        assertThat(get("topics/uo-mail/preview?scope=outcome&to=" + hourAgo)).startsWith("{\"count\":0");

        long waiting = ext.varde().push(Mail.class, "dora", "ok").taskId();
        ext.varde().push(Mail.class, "erik", "ok");
        assertThat(get("topics/uo-mail/preview?scope=queue&afterTaskId=" + waiting)).startsWith("{\"count\":1").contains("erik");
        assertThat(post("topics/uo-mail/tasks/cancel?identifier=dora")).isEqualTo("{\"cancelled\":1}");
        assertThat(get("topics/uo-mail/tasks")).contains("erik").doesNotContain("dora");
    }

    @Test
    void pausesAndResumesASchedule() throws Exception {
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO)) {
            scheduler.register(RecurringSchedule.fixedRate("night+shift", Mail.class, "x", "ok", Duration.ofHours(1)));
            assertThat(post("schedules/night%2Bshift/pause")).isEqualTo("{\"paused\":true}");
            assertThat(scheduler.find("night+shift").orElseThrow().paused()).isTrue();
            assertThat(get("schedules")).contains("\"name\":\"night+shift\"", "\"paused\":true");
            assertThat(post("schedules/night%2Bshift/resume")).isEqualTo("{\"resumed\":true}");
            assertThat(scheduler.find("night+shift").orElseThrow().paused()).isFalse();
            assertThat(post("schedules/unknown/pause")).isEqualTo("{\"paused\":false}");
        }
    }

    @Test
    void changesTheConcurrency() throws Exception {
        assertThat(client.post("/api/topics/uo-mail/concurrency").statusCode()).isEqualTo(400);
        assertThat(client.post("/api/topics/uo-mail/concurrency?perNode=many").statusCode()).isEqualTo(400);
        assertThat(post("topics/uo-mail/concurrency?perNode=4")).contains("\"perNode\":4", "\"cluster\":null");
        assertThat(post("topics/uo-mail/concurrency?perNode=4&cluster=9")).contains("\"perNode\":4", "\"cluster\":9");
        assertThat(get("concurrencies")).contains("\"topic\":\"uo-mail\"", "\"cluster\":9");
        assertThat(post("topics/uo-mail/concurrency/clear")).isEqualTo("{\"cleared\":true}");
        assertThat(get("concurrencies")).isEqualTo("[]");
    }

    @Test
    void aRateLimitNeedsItsNumbers() throws Exception {
        assertThat(client.post("/api/topics/uo-mail/rate-limit?permits=5").statusCode()).isEqualTo(400);
        assertThat(post("topics/uo-mail/rate-limit?permits=5&perMs=1000")).contains("\"permits\":5", "\"burst\":5");
        assertThat(post("topics/uo-mail/rate-limit/clear")).isEqualTo("{\"cleared\":true}");
    }

    @Test
    void showsAPayloadOnlyIfItIsText() throws Exception {
        assertThat(get("tasks/" + raw("application/json", "{\"a\":1}".getBytes(StandardCharsets.UTF_8))))
            .contains("{\\\"a\\\":1}");
        assertThat(get("tasks/" + raw("application/x-own", "plain".getBytes(StandardCharsets.UTF_8)))).contains("\"plain\"");
        assertThat(get("tasks/" + raw("application/x-own", new byte[] {1, 0, 2}))).contains("<binary 3 bytes>");
        assertThat(get("tasks/" + raw("application/json", new byte[0]))).contains("\"payloadText\":\"\"");
    }

    private long raw(String contentType, byte[] payload) {
        return ext.varde().admin().topic(Done.class).pushRaw(
            new ManualTask("raw", contentType, payload, Map.of(), Insertion.APPEND, null, false, null));
    }

    @Test
    void bulkActionsOnDeadLettersTouchOnlyWhatThePreviewCounts() throws Exception {
        ext.varde().push(TaskDraft.of(Mail.class, "a", "bad"));
        ext.tester().drain(Mail.class);

        assertThat(get("topics/uo-mail/preview?scope=dead_letter&errorContains=other")).contains("\"count\":0");
        assertThat(post("topics/uo-mail/dead-letters/discard?errorContains=other")).contains("\"discarded\":0");
        assertThat(post("topics/uo-mail/dead-letters/revive?errorContains=other")).contains("\"revived\":0");
        assertThat(post("topics/uo-mail/dead-letters/discard?errorContains=no%20such")).contains("\"discarded\":1");
    }
}
