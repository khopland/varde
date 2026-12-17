package io.github.khopland.varde.ui;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.flow.Flow;
import io.github.khopland.varde.flow.FlowTester;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.RunStatus;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowHandler;
import io.github.khopland.varde.flow.WorkflowOptions;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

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
        public String run(Flow flow, String id) throws Exception {
            flow.step("validate", () -> "valid:" + id);
            Go signal = flow.await(Go.class);
            return signal != null ? signal.value() : "";
        }
    }

    private final VardeFlows flows = VardeFlows.builder()
        .handler(new OrderWorkflow())
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(flows));

    @Test
    void servesFlowCountsRunsDetailsAndMutations() throws Exception {
        RunHandle<String> run = flows.start(OrderWorkflow.class, "ord-42", "42");
        FlowTester.of(flows, ext.tester()).drive(run);

        try (VardeUiServer server = VardeUiServer.builder(ext.varde(), ext.dataSource())
                .port(0)
                .authorizer(ex -> true)
                .flows(flows)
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
            assertThat(detail.body()).contains("\"name\":\"validate\"").contains("\"journal\":[");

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
}
