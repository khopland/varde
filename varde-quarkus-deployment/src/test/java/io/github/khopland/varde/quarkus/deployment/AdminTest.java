package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.quarkus.VardeTask;
import io.github.khopland.varde.quarkus.VardeWorkflow;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.VardeWorkflows;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The admin REST API, protected with a path policy as an application does it. */
class AdminTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.varde.admin.enabled", "true")
        .overrideConfigKey("quarkus.varde.admin.path", "/ops/varde/")
        .overrideConfigKey("quarkus.rest.path", "/api")
        .overrideConfigKey("quarkus.http.auth.basic", "true")
        .overrideRuntimeConfigKey("quarkus.http.auth.permission.varde.paths", "/api/ops/varde/*")
        .overrideRuntimeConfigKey("quarkus.http.auth.permission.varde.policy", "ops")
        .overrideRuntimeConfigKey("quarkus.http.auth.policy.ops.roles-allowed", "ops")
        .overrideConfigKey("quarkus.security.users.embedded.enabled", "true")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.plain-text", "true")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.users.alice", "a")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.roles.alice", "ops")
        .overrideRuntimeConfigKey("quarkus.varde.topics.fails.retry.max-attempts", "1");

    private static final String BASIC =
        "Basic " + Base64.getEncoder().encodeToString("alice:a".getBytes(StandardCharsets.UTF_8));

    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    @VardeName("target")
    interface Target extends TopicSpec<String> {}

    @Singleton
    static class Numbers implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
                @Override
                public CursorCodec<Long> cursors() {
                    return CursorCodec.number();
                }

                @Override
                public Long beginning(String partition) {
                    return 0L;
                }

                @Override
                public Page<String, Long> read(String partition, Long cursor, int max) {
                    return cursor == 0L ? Page.last(List.of("a", "b"), 2L) : Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext context) {}
    }

    static class Jobs {
        @VardeTask(name = "job")
        void job(String payload) {
            SEEN.add(payload);
        }

        @VardeTask(name = "fails")
        void fails(String payload) {
            throw new IllegalStateException("no " + payload);
        }

        @VardeWorkflow("waits")
        void waits(Flow flow) {
            flow.sleep(Duration.ofDays(1));
        }
    }

    /** The application's own errors stay its own. */
    @Path("/own")
    public static class Own {
        @GET
        public String fails() {
            throw new IllegalArgumentException("a bug");
        }
    }

    @Inject
    Varde varde;
    @Inject
    VardeWorkflows workflows;

    private static HttpResponse<String> send(String method, String path, String body) throws Exception {
        return TestApp.send(method, "/api/ops/varde" + path, body, "Authorization", BASIC);
    }

    private static HttpResponse<String> get(String path) throws Exception {
        return send("GET", path, null);
    }

    @Test
    void theApplicationProtectsItsPath() throws Exception {
        assertThat(TestApp.get("/api/ops/varde/health").statusCode()).isEqualTo(401);
        assertThat(get("/health").body()).contains("\"running\":true");
    }

    @Test
    void topicsArePausedInTheNameOfTheCaller() throws Exception {
        varde.push(TopicRef.of("job", String.class), "before", "before");
        assertThat(send("POST", "/topics/job/pause", "{\"reason\":\"deploy\"}").body()).isEqualTo("{\"paused\":true}");
        assertThat(get("/topics").body()).contains("\"deploy\"");
        assertThat(get("/history").body()).contains("\"alice\"");
        assertThat(send("POST", "/topics/job/resume", null).body()).isEqualTo("{\"resumed\":true}");
        assertThat(send("POST", "/topics/job/pause", null).statusCode()).isEqualTo(200);
        assertThat(send("POST", "/topics/job/resume", null).statusCode()).isEqualTo(200);
    }

    @Test
    void tasksArePushedQueriedAndRevived() throws Exception {
        String pushed = send("POST", "/topics/job/tasks",
            "[{\"identifier\":\"raw\",\"payload\":\"\\\"raw payload\\\"\",\"headers\":{\"a\":\"b\"},\"insertion\":\"APPEND\",\"suspended\":true}]").body();
        String id = pushed.replaceAll("\\D", "");
        assertThat(get("/topics/job/suspended").body()).contains("\"raw\"");
        assertThat(get("/tasks/" + id).body()).contains("\"raw\"");
        assertThat(get("/tasks/" + id + "/explain").statusCode()).isEqualTo(200);
        assertThat(get("/resolve-task-id?preceding=true&timestamp="
            + URLEncoder.encode(Instant.now().plusSeconds(60).toString(), StandardCharsets.UTF_8)).statusCode()).isEqualTo(200);
        assertThat(get("/resolve-task-id").body()).isEqualTo("{\"error\":\"timestamp is required\"}");
        assertThat(send("POST", "/topics/job/suspended/resume", "{\"taskIds\":[" + id + "]}").statusCode()).isEqualTo(200);
        await(SEEN, () -> SEEN.contains("raw payload"));
        assertThat(get("/tasks/999999").statusCode()).isEqualTo(404);

        varde.push(TopicRef.of("fails", String.class), "f", "luck");
        await("the dead letter", () -> varde.admin().topic("fails").stats().deadLetter() == 1);
        assertThat(get("/topics/fails/dead-letters").body()).contains("no luck");
        assertThat(get("/topics/fails/stats").body()).contains("\"deadLetter\":1");
        assertThat(send("POST", "/topics/fails/dry-run", "{\"scope\":\"DEAD_LETTER\"}").statusCode()).isEqualTo(200);
        assertThat(send("POST", "/topics/fails/dead-letters/discard", "{\"reason\":\"test\"}").body()).isEqualTo("{\"discarded\":1}");
    }

    @Test
    void errorsSayWhatIsWrong() throws Exception {
        HttpResponse<String> empty = send("POST", "/topics/job/tasks", "[]");
        assertThat(empty.statusCode()).isEqualTo(400);
        assertThat(empty.body()).isEqualTo("{\"error\":\"At least one task is required\"}");
        assertThat(send("PUT", "/rate-limits/job", "{\"permits\":10,\"per\":\"PT1S\"}").statusCode()).isEqualTo(200);
        assertThat(send("PUT", "/rate-limits/job", "{\"permits\":20,\"per\":\"PT1S\",\"expectedRevision\":99}").statusCode())
            .isEqualTo(409);
        assertThat(get("/rate-limits").body()).contains("\"permits\":10");
        assertThat(send("DELETE", "/rate-limits/job", null).body()).isEqualTo("{\"cleared\":true}");
        assertThat(TestApp.get("/api/own").statusCode()).isEqualTo(500);
    }

    @Test
    void feedsArePausedAlsoByPartition() throws Exception {
        await("the feed", () -> {
            try {
                return get("/feeds/numbers").body().contains("\"partitions\":[{");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });
        assertThat(get("/feeds").body()).contains("\"numbers\"");
        assertThat(get("/feeds/numbers/peek?from=beginning").body()).contains("\"a\"", "\"b\"");
        assertThat(send("POST", "/feeds/numbers/pause", "{\"reason\":\"test\"}").body()).isEqualTo("{\"paused\":true}");
        String partition = partition();
        assertThat(send("POST", "/feeds/numbers/partitions/" + partition + "/pause", null).body()).isEqualTo("{\"paused\":true}");
        assertThat(send("POST", "/feeds/numbers/partitions/" + partition + "/resume", null).statusCode()).isEqualTo(200);
        assertThat(send("POST", "/feeds/numbers/resume", null).statusCode()).isEqualTo(200);
        assertThat(send("POST", "/feeds/numbers/seek", "{\"position\":\"beginning\"}").statusCode()).isEqualTo(200);
        assertThat(get("/feeds/unknown").statusCode()).isEqualTo(404);
    }

    private static String partition() throws Exception {
        java.util.regex.Matcher name = java.util.regex.Pattern.compile("\"partition\":\"([^\"]+)\"").matcher(get("/feeds/numbers").body());
        assertThat(name.find()).isTrue();
        return name.group(1);
    }

    @Test
    void workflowsAreListedAndCancelled() throws Exception {
        RunHandle<Void> run = workflows.start("waits", "w-1", null, Void.class);
        assertThat(get("/flows/workflows").body()).contains("\"waits\"");
        assertThat(get("/flows/runs?workflow=waits&status=WAITING&status=RUNNING").statusCode()).isEqualTo(200);
        assertThat(get("/flows/runs?workflow=waits").body()).contains(run.id().toString());
        assertThat(get("/flows/runs/" + run.id()).body()).contains("\"w-1\"");
        assertThat(send("POST", "/flows/runs/" + run.id() + "/cancel", "{\"reason\":\"test\"}").body()).contains("\"cancel\"");
        assertThat(get("/flows/counts").body()).contains("\"waits\"");
    }
}
