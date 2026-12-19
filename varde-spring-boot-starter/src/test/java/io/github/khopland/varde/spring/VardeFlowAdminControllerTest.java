package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.flow.FlowTester;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.RunOutcome;
import io.github.khopland.varde.flow.RunStatus;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowHandler;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.MediaType;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** {@link VardeFlowAdminController} and {@link VardeFlowHealthIndicator} on a real engine with workflows. */
class VardeFlowAdminControllerTest {

    @VardeName("admin-orders")
    @FunctionalInterface
    interface AdminOrdersWorkflow extends WorkflowHandler<String, String> {}

    private final AtomicBoolean fail = new AtomicBoolean(true);

    private final VardeFlows flows = VardeFlows.builder()
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.none()))
        .handler((AdminOrdersWorkflow) (flow, in) -> {
            String checked = flow.step("check", () -> in.toUpperCase(java.util.Locale.ROOT));
            if (fail.get()) {
                throw new IllegalStateException("warehouse offline");
            }
            return checked;
        })
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b.configure(flows));

    private FlowTester tester;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        tester = FlowTester.of(flows, ext.tester());
        mvc = MockMvcBuilders.standaloneSetup(new VardeFlowAdminController(flows)).build();
    }

    @Test
    void inspectsRunsAndRerunsAFailedOne() throws Exception {
        RunHandle<String> run = tester.start(AdminOrdersWorkflow.class, "order-1", "a");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        String id = run.id().toString();

        mvc.perform(get("/varde/admin/flows/workflows"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[0]").value("admin-orders"));
        mvc.perform(get("/varde/admin/flows/counts").param("workflow", "admin-orders"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.FAILED").value(1));
        mvc.perform(get("/varde/admin/flows/runs").param("status", "FAILED", "STUCK").param("businessKeyPrefix", "order-"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.total").value(1))
            .andExpect(jsonPath("$.runs[0].id").value(id))
            .andExpect(jsonPath("$.runs[0].error.message").value("warehouse offline"));
        mvc.perform(get("/varde/admin/flows/runs").param("status", "COMPLETED"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.total").value(0));
        mvc.perform(get("/varde/admin/flows/runs/" + id))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("FAILED"))
            .andExpect(jsonPath("$.businessKey").value("order-1"));
        mvc.perform(get("/varde/admin/flows/runs/" + id + "/journal"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[0].name").value("check"));
        mvc.perform(get("/varde/admin/flows/runs/" + id + "/signals")).andExpect(status().isOk()).andExpect(jsonPath("$").isEmpty());
        mvc.perform(get("/varde/admin/flows/runs/" + id + "/state")).andExpect(status().isOk()).andExpect(jsonPath("$").isEmpty());
        mvc.perform(get("/varde/admin/flows/runs/" + id + "/children")).andExpect(status().isOk()).andExpect(jsonPath("$").isEmpty());
        mvc.perform(get("/varde/admin/flows/runs/" + UUID.randomUUID())).andExpect(status().isNotFound());

        // Fixed: rerun it from the start
        fail.set(false);
        mvc.perform(post("/varde/admin/flows/runs/" + id + "/rerun"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.action").value("rerun"))
            .andExpect(jsonPath("$.applied").value(true));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("A"));

        // Actions on a missing run change nothing, bad input is a 400
        mvc.perform(post("/varde/admin/flows/runs/" + UUID.randomUUID() + "/cancel")
                .contentType(MediaType.APPLICATION_JSON).content("{\"reason\":\"no longer needed\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.applied").value(false));
        mvc.perform(post("/varde/admin/flows/runs/" + id + "/reset")
                .contentType(MediaType.APPLICATION_JSON).content("{\"upToSeq\":-1}"))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.error").value("upToSeq must be >= 0"));
        mvc.perform(get("/varde/admin/flows/runs").param("limit", "0")).andExpect(status().isBadRequest());
    }

    @Test
    void resetRejectsABodyWithoutUpToSeqAndKeepsTheJournal() throws Exception {
        RunHandle<String> run = tester.start(AdminOrdersWorkflow.class, "order-4", "d");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        String id = run.id().toString();
        int journalSize = flows.admin().journal(run.id()).size();
        assertThat(journalSize).isPositive();

        for (String body : List.of("{}", "{\"upToSeqq\":3}", "{\"upToSeq\":null}")) {
            mvc.perform(post("/varde/admin/flows/runs/" + id + "/reset")
                    .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("upToSeq is required"));
        }
        assertThat(flows.admin().journal(run.id())).hasSize(journalSize);
        assertThat(flows.admin().run(run.id()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);

        mvc.perform(post("/varde/admin/flows/runs/" + id + "/reset")
                .contentType(MediaType.APPLICATION_JSON).content("{\"upToSeq\":0}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.applied").value(true));
    }

    @Test
    void cancelsAndTerminatesWithAReason() throws Exception {
        fail.set(false);
        RunHandle<String> waiting = tester.start(AdminOrdersWorkflow.class, "order-2", "b");
        mvc.perform(post("/varde/admin/flows/runs/" + waiting.id() + "/terminate")
                .contentType(MediaType.APPLICATION_JSON).content("{\"reason\":\"duplicate order\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.applied").value(true));
        assertThat(flows.admin().run(waiting.id()).orElseThrow().status()).isEqualTo(RunStatus.TERMINATED);
    }

    @Test
    void healthIsDownWhileARunIsStuckAndListsIt() throws Exception {
        VardeFlowHealthIndicator indicator = new VardeFlowHealthIndicator(flows);
        fail.set(false);
        RunHandle<String> run = tester.start(AdminOrdersWorkflow.class, "order-3", "c");
        tester.runToEnd(run);

        Health healthy = indicator.health();
        assertThat(healthy.getStatus()).isEqualTo(Status.UP);
        assertThat(healthy.getDetails()).containsEntry("running", true);
        assertThat(healthy.getDetails().get("runs").toString()).contains("COMPLETED=1");

        // As replay leaves a run whose code no longer matches its journal
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.executeUpdate("UPDATE varde.flow_run SET status = 7 WHERE id = '" + run.id() + "'");
        }
        Health stuck = indicator.health();
        assertThat(stuck.getStatus()).isEqualTo(Status.DOWN);
        assertThat(stuck.getDetails()).containsEntry("needsOperator", 1L);
        assertThat(stuck.getDetails().get("stuckRuns").toString())
            .contains(run.id().toString()).contains("order-3").contains("STUCK");
    }

    @Test
    void healthIsUnknownBeforeTheFlowsStart() {
        VardeFlows notStarted = VardeFlows.builder().build();
        assertThat(new VardeFlowHealthIndicator(notStarted).health().getStatus()).isEqualTo(Status.UNKNOWN);
    }

    @Test
    void autoConfiguresTheControllerUnderTheAdminFlagAndTheHealthIndicatorAlways() {
        WebApplicationContextRunner runner = new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeFlowAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeAdminAutoConfiguration.class,
                VardeHealthAutoConfiguration.class))
            .withPropertyValues("varde.auto-start=false")
            .withBean(javax.sql.DataSource.class,
                () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"));

        runner.withPropertyValues("varde.admin.enabled=true").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasSingleBean(VardeFlowAdminController.class);
            assertThat(ctx).hasSingleBean(VardeFlowHealthIndicator.class);
        });
        runner.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).doesNotHaveBean(VardeFlowAdminController.class);
            assertThat(ctx).hasSingleBean(VardeFlowHealthIndicator.class);
        });
        runner.withPropertyValues("varde.admin.enabled=true")
            .withClassLoader(new FilteredClassLoader(VardeFlows.class))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(VardeFlowAdminController.class);
                assertThat(ctx).doesNotHaveBean(VardeFlowHealthIndicator.class);
            });
    }
}
