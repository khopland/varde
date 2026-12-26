package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.micrometer.MicrometerWorkflowObserver;
import io.github.khopland.varde.micrometer.VardeWorkflowMetrics;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowObserver;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;

/** Metrics and gauges of workflows. */
@Singleton
public final class WorkflowMetricsModule implements VardeModule, ObserverSource<WorkflowObserver> {
    private final VardeConfig.Metrics config;
    private final MeterRegistry registry;
    private final Instance<VardeWorkflows> workflows;
    private @Nullable VardeWorkflowMetrics gauges;

    WorkflowMetricsModule(VardeConfig config, MeterRegistry registry, Instance<VardeWorkflows> workflows) {
        this.config = config.metrics();
        this.registry = registry;
        this.workflows = workflows;
    }

    @Override
    public void addTo(List<WorkflowObserver> observers) {
        if (observers.stream().noneMatch(MicrometerWorkflowObserver.class::isInstance)) {
            observers.add(new MicrometerWorkflowObserver(registry));
        }
    }

    @Override
    public void start(Varde varde) {
        if (config.queueGaugesEnabled()) {
            VardeWorkflowMetrics.Builder builder = VardeWorkflowMetrics.builder(workflows.get())
                .refreshInterval(config.queueRefreshInterval())
                .queryTimeout(config.queueQueryTimeout())
                .backoffFactor(config.queueBackoffFactor());
            config.queueMaxRefreshInterval().ifPresent(builder::maxRefreshInterval);
            gauges = builder.build();
            gauges.bindTo(registry);
        }
    }

    @Override
    public void stop() {
        if (gauges != null) {
            gauges.close();
        }
    }
}
