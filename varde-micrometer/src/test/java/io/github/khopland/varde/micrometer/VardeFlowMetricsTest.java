package io.github.khopland.varde.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.flow.FlowTester;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowOptions;
import io.github.khopland.varde.flow.WorkflowRef;
import io.github.khopland.varde.junit.VardeExtension;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class VardeFlowMetricsTest {

    private static final WorkflowRef<String, String> GREET =
        WorkflowRef.of("greet", String.class, String.class);

    private final VardeFlows flows = VardeFlows.builder()
        .workflow(GREET, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, name) -> flow.step("say", () -> "hi " + name))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(flows));

    @Test
    void exposesWorkflowAndStatusGauges() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        VardeFlowMetrics metrics = new VardeFlowMetrics(flows, Duration.ZERO);
        metrics.bindTo(registry);

        RunHandle<String> run = flows.start(GREET, "k1", "Ada");
        FlowTester.of(flows, ext.tester()).runToEnd(run);
        metrics.refresh();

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
}
