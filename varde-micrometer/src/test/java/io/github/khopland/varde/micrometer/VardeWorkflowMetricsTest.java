package io.github.khopland.varde.micrometer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowTester;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowOptions;
import io.github.khopland.varde.junit.VardeExtension;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class VardeWorkflowMetricsTest {

    @VardeName("greet")
    static final class GreetWorkflow implements WorkflowHandler<String, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps
                .step("say", String.class, (run, _) -> "hi " + run.input())
                .returns(String.class);
        }
    }

    private final VardeWorkflows flows = VardeWorkflows.of(new GreetWorkflow());

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(flows));

    @Test
    void exposesWorkflowAndStatusGauges() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        VardeWorkflowMetrics metrics = new VardeWorkflowMetrics(flows, Duration.ZERO);
        metrics.bindTo(registry);

        RunHandle<String> run = flows.start(GreetWorkflow.class, "k1", "Ada");
        WorkflowTester.of(flows, ext.tester()).runToEnd(run);
        metrics.refreshNow();

        Gauge workflows = registry.find("varde.workflow.workflows").gauge();
        assertThat(workflows).isNotNull();
        assertThat(workflows.value()).isEqualTo(1.0);

        Gauge completed = registry.find("varde.workflow.runs")
            .tag("workflow", "greet")
            .tag("status", "completed")
            .gauge();
        assertThat(completed).isNotNull();
        assertThat(completed.value()).isEqualTo(1.0);

        Gauge attention = registry.find("varde.workflow.runs.attention").gauge();
        assertThat(attention).isNotNull();
        assertThat(attention.value()).isEqualTo(0.0);
    }

    @Test
    void builderTakesTheQueueMetricsSettings() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (VardeWorkflowMetrics metrics = VardeWorkflowMetrics.builder(flows)
            .refreshInterval(Duration.ofSeconds(2))
            .queryTimeout(Duration.ZERO)
            .backoffFactor(1.5)
            .maxRefreshInterval(Duration.ofSeconds(3))
            .build()) {
            metrics.bindTo(registry);
            RunHandle<String> run = flows.start(GreetWorkflow.class, "k2", "Bo");
            WorkflowTester.of(flows, ext.tester()).runToEnd(run);
            metrics.refreshNow();

            assertThat(registry.get(VardeWorkflowMetrics.WORKFLOWS).gauge().value()).isEqualTo(1.0);
            assertThat(registry.get(VardeWorkflowMetrics.RUNS).tag("status", "completed").gauge().value()).isEqualTo(1.0);
            assertThat(registry.get(VardeWorkflowMetrics.RUNS_ATTENTION).gauge().value()).isZero();
            assertThat(metrics.lastRefreshDuration().isNegative()).isFalse();
            assertThat(metrics.nextRefreshDelay()).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(3));
        }
    }

    @Test
    void builderRejectsBadSettings() {
        assertThatThrownBy(() -> VardeWorkflowMetrics.builder(flows).backoffFactor(0.5).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeWorkflowMetrics.builder(flows).queryTimeout(Duration.ofSeconds(-1)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeWorkflowMetrics.builder(flows)
            .refreshInterval(Duration.ofMinutes(1)).maxRefreshInterval(Duration.ofSeconds(1)).build())
            .isInstanceOf(IllegalArgumentException.class);
    }
}
