package io.github.khopland.varde.micrometer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.flow.Flow;
import io.github.khopland.varde.flow.FlowTester;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowHandler;
import io.github.khopland.varde.flow.WorkflowOptions;
import io.github.khopland.varde.junit.VardeExtension;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class VardeFlowMetricsTest {

    @VardeName("greet")
    static final class GreetWorkflow implements WorkflowHandler<String, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public String run(Flow flow, String name) throws Exception {
            return flow.step("say", () -> "hi " + name);
        }
    }

    private final VardeFlows flows = VardeFlows.of(new GreetWorkflow());

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(flows));

    @Test
    void exposesWorkflowAndStatusGauges() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        VardeFlowMetrics metrics = new VardeFlowMetrics(flows, Duration.ZERO);
        metrics.bindTo(registry);

        RunHandle<String> run = flows.start(GreetWorkflow.class, "k1", "Ada");
        FlowTester.of(flows, ext.tester()).runToEnd(run);
        metrics.refreshNow();

        Gauge workflows = registry.find("varde.flow.workflows").gauge();
        assertThat(workflows).isNotNull();
        assertThat(workflows.value()).isEqualTo(1.0);

        Gauge completed = registry.find("varde.flow.runs")
            .tag("workflow", "greet")
            .tag("status", "completed")
            .gauge();
        assertThat(completed).isNotNull();
        assertThat(completed.value()).isEqualTo(1.0);

        Gauge attention = registry.find("varde.flow.runs.attention").gauge();
        assertThat(attention).isNotNull();
        assertThat(attention.value()).isEqualTo(0.0);
    }

    @Test
    void builderTakesTheQueueMetricsSettings() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (VardeFlowMetrics metrics = VardeFlowMetrics.builder(flows)
            .refreshInterval(Duration.ofSeconds(2))
            .queryTimeout(Duration.ZERO)
            .backoffFactor(1.5)
            .maxRefreshInterval(Duration.ofSeconds(3))
            .build()) {
            metrics.bindTo(registry);
            RunHandle<String> run = flows.start(GreetWorkflow.class, "k2", "Bo");
            FlowTester.of(flows, ext.tester()).runToEnd(run);
            metrics.refreshNow();

            assertThat(registry.get(VardeFlowMetrics.WORKFLOWS).gauge().value()).isEqualTo(1.0);
            assertThat(registry.get(VardeFlowMetrics.RUNS).tag("status", "completed").gauge().value()).isEqualTo(1.0);
            assertThat(registry.get(VardeFlowMetrics.RUNS_ATTENTION).gauge().value()).isZero();
            assertThat(metrics.lastRefreshDuration().isNegative()).isFalse();
            assertThat(metrics.nextRefreshDelay()).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(3));
        }
    }

    @Test
    void builderRejectsBadSettings() {
        assertThatThrownBy(() -> VardeFlowMetrics.builder(flows).backoffFactor(0.5).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeFlowMetrics.builder(flows).queryTimeout(Duration.ofSeconds(-1)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeFlowMetrics.builder(flows)
            .refreshInterval(Duration.ofMinutes(1)).maxRefreshInterval(Duration.ofSeconds(1)).build())
            .isInstanceOf(IllegalArgumentException.class);
    }
}
