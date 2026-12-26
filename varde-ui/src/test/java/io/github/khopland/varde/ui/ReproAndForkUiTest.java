package io.github.khopland.varde.ui;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.FlowHandler;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowOptions;
import io.github.khopland.varde.workflow.WorkflowTester;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class ReproAndForkUiTest {

    record OrderPayload(String orderId, String email) {}
    record Customer(String name, boolean approved) {}

    interface OrdersTopic extends TopicSpec<OrderPayload> {}

    @VardeName("checkout-repro")
    static final class CheckoutFlow implements FlowHandler<OrderPayload, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public String run(OrderPayload order, Flow flow) {
            Customer c = flow.step("load", () -> new Customer(order.orderId(), false));
            return flow.step("charge", () -> {
                if (!c.approved()) {
                    throw new IllegalStateException("not approved");
                }
                return "charged:" + c.name();
            });
        }
    }

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private final VardeWorkflows flows = VardeWorkflows.of(new CheckoutFlow());

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(MAPPER))
            .handler(TopicHandler.forTopic(OrdersTopic.class, _ -> Decision.deadLetter(new RuntimeException("boom"))))
            .configure(flows));

    @Test
    void servesReproExportsAndTimeTravelForkAndPatchEndpoints() throws Exception {
        var pushed = ext.varde().push(TaskDraft.of(OrdersTopic.class, "ord-1",
                new OrderPayload("ord-1", "secret@example.com"))
            .toBuilder().header("Authorization", "Bearer tok").build());
        ext.tester().drain(OrdersTopic.class);

        WorkflowTester wt = WorkflowTester.of(flows, ext.tester());
        RunHandle<String> run = wt.start(CheckoutFlow.class, "chk-1", new OrderPayload("ord-1", "secret@example.com"));
        assertThat(wt.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);

        try (VardeUiServer server = VardeUiServer.builder(ext.varde(), ext.dataSource())
                .port(0)
                .workflows(flows)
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

            // 4) Workflow repro export succeeds
            HttpResponse<String> flowRepro = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/flows/runs/" + run.id() + "/repro"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(flowRepro.statusCode()).isEqualTo(200);
            ReproBundle parsedFlow = ReproBundle.fromJson(MAPPER.readTree(flowRepro.body()).get("bundleJson").asString());
            assertThat(parsedFlow.workflow().workflowName()).isEqualTo("checkout-repro");

            // 5) Fork preview + Fork + Patch-Resume
            String forkBody = """
                {
                  "newBusinessKey": "chk-1-forked",
                  "stepOverrides": { "load": { "contentType": "json", "text": "{\\"name\\":\\"ord-1\\",\\"approved\\":true}" } },
                  "reason": "approved by ops"
                }
                """;
            HttpResponse<String> preview = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/flows/runs/" + run.id() + "/fork/preview"))
                .header(VardeUi.CSRF_HEADER, "1")
                .POST(HttpRequest.BodyPublishers.ofString(forkBody)).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(preview.statusCode()).isEqualTo(200);
            assertThat(MAPPER.readTree(preview.body()).get("valid").asBoolean()).isTrue();

            HttpResponse<String> forked = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/flows/runs/" + run.id() + "/fork"))
                .header(VardeUi.CSRF_HEADER, "1")
                .POST(HttpRequest.BodyPublishers.ofString(forkBody)).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(forked.statusCode()).isEqualTo(200);
            assertThat(MAPPER.readTree(forked.body()).get("businessKey").asString()).isEqualTo("chk-1-forked");

            HttpResponse<String> patched = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/flows/runs/" + run.id() + "/patch-resume"))
                .header(VardeUi.CSRF_HEADER, "1")
                .POST(HttpRequest.BodyPublishers.ofString(forkBody)).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(patched.statusCode()).isEqualTo(200);
            assertThat(wt.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("charged:ord-1"));
        }
    }
}
