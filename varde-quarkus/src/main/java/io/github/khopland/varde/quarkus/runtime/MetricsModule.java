package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.arc.All;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;

/** Task metrics, and the gauges of the queues. */
@Singleton
public final class MetricsModule implements VardeModule {
    private final VardeConfig.Metrics config;
    private final MeterRegistry registry;
    private final List<VardeObserver> observers;
    private @Nullable VardeQueueMetrics gauges;

    MetricsModule(VardeConfig config, MeterRegistry registry, @All List<VardeObserver> observers) {
        this.config = config.metrics();
        this.registry = registry;
        this.observers = observers;
    }

    @Override
    public void configure(Varde.Builder builder) {
        if (observers.stream().noneMatch(MicrometerVardeObserver.class::isInstance)) {
            builder.observer(new MicrometerVardeObserver(registry));
        }
    }

    @Override
    public void start(Varde varde) {
        if (config.queueGaugesEnabled()) {
            VardeQueueMetrics.Builder builder = VardeQueueMetrics.builder(varde)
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
