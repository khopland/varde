package io.github.khopland.varde.ui;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class ReproUiTest {

    record OrderPayload(String orderId, String email) {}

    interface OrdersTopic extends TopicSpec<OrderPayload> {}

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(MAPPER))
            .handler(TopicHandler.forTopic(OrdersTopic.class, _ -> Decision.deadLetter(new RuntimeException("boom")))));

    @Test
    void servesReproExports() throws Exception {
        var pushed = ext.varde().push(TaskDraft.of(OrdersTopic.class, "ord-1",
                new OrderPayload("ord-1", "secret@example.com"))
            .toBuilder().header("Authorization", "Bearer tok").build());
        ext.tester().drain(OrdersTopic.class);

        try (VardeUiServer server = VardeUiServer.builder(ext.varde(), ext.dataSource())
                .port(0)
                .users(ex -> {
                    String role = ex.getRequestHeaders().getFirst("X-Test-Role");
                    if ("nopayload".equals(role)) {
                        return new UiUser("viewer-no-payload", false, false);
                    }
                    return UiUser.operator("kari");
                })
                .build()) {
            server.start();
            HttpClient http = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + server.port();

            // 1) Task repro export requires seesPayloads()
            HttpResponse<String> forbidden = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/tasks/" + pushed.taskId() + "/repro"))
                .header("X-Test-Role", "nopayload").GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(forbidden.statusCode()).isEqualTo(403);

            // 2) Task repro export succeeds and redacts email & Authorization
            HttpResponse<String> taskRepro = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/tasks/" + pushed.taskId() + "/repro"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(taskRepro.statusCode()).isEqualTo(200);
            JsonNode taskJson = MAPPER.readTree(taskRepro.body());
            assertThat(taskJson.get("redactionProfile").asString()).isEqualTo("default");
            ReproBundle parsedTask = ReproBundle.fromJson(taskJson.get("bundleJson").asString());
            assertThat(parsedTask.task().headers()).containsEntry("Authorization", "[REDACTED]");

            // 3) Unredacted export is rejected by default
            HttpResponse<String> unredacted = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/tasks/" + pushed.taskId() + "/repro?redact=none"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(unredacted.statusCode()).isEqualTo(403);
        }
    }
}
