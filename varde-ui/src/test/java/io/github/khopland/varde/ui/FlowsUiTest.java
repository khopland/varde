package io.github.khopland.varde.ui;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowTester;
import io.github.khopland.varde.workflow.KeyUniqueness;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.StartOptions;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowOptions;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class FlowsUiTest {

    @VardeName("go")
    record Go(String value) {}

    @VardeName("order")
    static final class OrderWorkflow implements WorkflowHandler<String, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps
                .step("validate", String.class, (run, _) -> "valid:" + run.input())
                .await("go", Go.class)
                .returns((run, ctx) -> ctx.probe(run, Go.class).map(Go::value).orElse(""));
        }
    }

    private final VardeWorkflows flows = VardeWorkflows.builder()
        .handlers(new OrderWorkflow())
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).configure(flows));

    @Test
    void servesFlowCountsRunsDetailsAndMutations() throws Exception {
        RunHandle<String> run = flows.start(OrderWorkflow.class, "ord-42", "42");
        WorkflowTester.of(flows, ext.tester()).drive(run);

        try (VardeUiServer server = VardeUiServer.builder(ext.varde(), ext.dataSource())
                .port(0)
                .authorizer(ex -> true)
                .workflows(flows)
                .build()) {
            server.start();
            String base = "http://127.0.0.1:" + server.port();
            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> counts = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/flows/counts")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(counts.statusCode()).isEqualTo(200);
            assertThat(counts.body()).contains("\"workflow\":\"order\"").contains("\"WAITING\":1");

            HttpResponse<String> list = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/flows/runs?workflow=order&status=WAITING")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(list.statusCode()).isEqualTo(200);
            assertThat(list.body()).contains(run.id().toString()).contains("\"businessKey\":\"ord-42\"");

            HttpResponse<String> detail = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/flows/runs/" + run.id())).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(detail.statusCode()).isEqualTo(200);
            assertThat(detail.body()).contains("\"name\":\"validate\"").contains("\"payloadText\":\"\\\"valid:42\\\"\"")
                .contains("\"inputText\":\"\\\"42\\\"\"").contains("\"outputText\":null");

            HttpResponse<String> terminate = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/flows/runs/" + run.id() + "/terminate?reason=ops"))
                    .header("X-Varde-Csrf", "1")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(terminate.statusCode()).isEqualTo(200);
            assertThat(terminate.body()).isEqualTo("{\"updated\":true}");
            assertThat(flows.admin().run(run.id()).orElseThrow().status()).isEqualTo(RunStatus.TERMINATED);
        }
    }

    @Test
    void aViewerSeesTheStepsOfARunButNotWhatTheyCarry() throws Exception {
        RunHandle<String> run = flows.start(OrderWorkflow.class, "ord-7", "secret");
        WorkflowTester.of(flows, ext.tester()).drive(run);
        try (VardeUiServer server = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0).users(_ -> UiUser.viewer("bob")).workflows(flows).build()) {
            server.start();
            try (UiClient client = new UiClient(server)) {
                assertThat(client.get("/api/flows/runs/" + run.id()).body())
                    .contains("\"name\":\"validate\"").doesNotContain("secret");
                assertThat(client.post("/api/flows/runs/" + run.id() + "/cancel").statusCode()).isEqualTo(403);
            }
        }
    }

    @Test
    void countsEveryWorkflowAndListsFromTheFirstRun() throws Exception {
        RunHandle<String> run = flows.start(OrderWorkflow.class, "ord-1", "1");
        WorkflowTester.of(flows, ext.tester()).drive(run);
        // As a workflow that runs in another application, or was removed from this one
        try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute("UPDATE " + ext.varde().schema() + ".workflow_run SET workflow_name = 'elsewhere'");
        }
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient client = new UiClient(server)) {
                assertThat(client.get("/api/flows/counts").body()).isEqualTo(
                    "[{\"workflow\":\"elsewhere\",\"counts\":{\"WAITING\":1}},{\"workflow\":\"order\",\"counts\":{}}]");
                assertThat(client.get("/api/flows/runs?offset=0").body()).contains(run.id().toString());
                assertThat(client.get("/api/flows/runs?offset=1").body()).isEqualTo("[]");
            }
        }
    }

    @Test
    void aBusinessKeyTakenByAnotherRunIsAConflict() throws Exception {
        StartOptions whileOpen = StartOptions.defaults().keyUniqueness(KeyUniqueness.WHILE_OPEN);
        RunHandle<String> first = flows.start(OrderWorkflow.class, "ord-1", "1", whileOpen);
        flows.admin().terminate(first.id(), "stop");
        flows.start(OrderWorkflow.class, "ord-1", "2", whileOpen);
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient client = new UiClient(server)) {
                for (String action : new String[] {"retry", "rerun"}) {
                    HttpResponse<String> response = client.post("/api/flows/runs/" + first.id() + "/" + action);
                    assertThat(response.statusCode()).isEqualTo(409);
                    assertThat(response.body()).contains("already claims its business key");
                }
                HttpResponse<String> cancel = client.post("/api/flows/runs/" + first.id() + "/cancel");
                assertThat(cancel.body()).isEqualTo("{\"updated\":false}");
            }
        }
        assertThat(first.status()).isEqualTo(RunStatus.TERMINATED);
    }

    @Test
    void anOperatorSignalsARunResetsItToAStepAndTakesItsSnapshot() throws Exception {
        RunHandle<String> run = flows.start(OrderWorkflow.class, "ord-9", "9");
        WorkflowTester tester = WorkflowTester.of(flows, ext.tester());
        tester.drive(run);
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient client = new UiClient(server)) {
                String runPath = "/api/flows/runs/" + run.id();
                assertThat(client.get(runPath).body()).contains("\"stepPath\":\"validate\"")
                    .contains("\"signalNames\":[\"go\"]").contains("\"resumesAt\":[\"go\"]").contains("\"problems\":[]");

                HttpResponse<String> unknown = client.post(runPath + "/signal?name=stop", "{}");
                assertThat(unknown.statusCode()).isEqualTo(400);
                assertThat(unknown.body()).contains("wait for go");
                assertThat(client.post(runPath + "/signal?name=go", "{oops").statusCode()).isEqualTo(400);
                assertThat(client.post(runPath + "/signal?name=go&dedupKey=k1", "{\"value\":\"yes\"}").body())
                    .isEqualTo("{\"delivery\":\"DELIVERED\"}");
                assertThat(client.post(runPath + "/signal?name=go&dedupKey=k1", "{\"value\":\"no\"}").body())
                    .isEqualTo("{\"delivery\":\"DUPLICATE\"}");
                tester.drive(run);
                assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);

                HttpResponse<String> snapshot = client.get(runPath + "/snapshot");
                assertThat(snapshot.statusCode()).isEqualTo(200);
                assertThat(snapshot.body()).contains("\"fileName\":\"order-ord-9.run\"").contains("varde-run-snapshot 1");

                assertThat(client.post(runPath + "/reset").statusCode()).isEqualTo(400);
                assertThat(client.post(runPath + "/reset?step=go").body()).isEqualTo("{\"updated\":true}");
                assertThat(run.status()).isEqualTo(RunStatus.RUNNING);
                tester.drive(run);
                assertThat(run.outcome()).as("the step that took the signal gave it back")
                    .contains(new RunOutcome.Completed<>("yes"));
            }
        }
        try (VardeUiServer server = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0).users(_ -> UiUser.viewer("bob")).workflows(flows).build()) {
            server.start();
            try (UiClient client = new UiClient(server)) {
                assertThat(client.get("/api/flows/runs/" + run.id() + "/snapshot").statusCode()).isEqualTo(403);
                assertThat(client.post("/api/flows/runs/" + run.id() + "/signal?name=go", "{}").statusCode()).isEqualTo(403);
                assertThat(client.post("/api/flows/runs/" + run.id() + "/reset?step=go").statusCode()).isEqualTo(403);
            }
        }
    }

    private VardeUiServer server() {
        return VardeUiServer.builder(ext.varde(), ext.dataSource()).port(0).authorizer(_ -> true).workflows(flows).build();
    }
}
