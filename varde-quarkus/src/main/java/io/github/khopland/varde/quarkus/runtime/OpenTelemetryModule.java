package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.opentelemetry.OpenTelemetryVardeObserver;

import io.opentelemetry.api.OpenTelemetry;
import io.quarkus.arc.All;
import jakarta.inject.Singleton;

/** Traces tasks. */
@Singleton
public final class OpenTelemetryModule implements VardeModule {
    private final VardeConfig config;
    private final OpenTelemetry openTelemetry;
    private final List<VardeObserver> observers;

    OpenTelemetryModule(VardeConfig config, OpenTelemetry openTelemetry, @All List<VardeObserver> observers) {
        this.config = config;
        this.openTelemetry = openTelemetry;
        this.observers = observers;
    }

    @Override
    public void configure(Varde.Builder builder) {
        if (observers.stream().noneMatch(OpenTelemetryVardeObserver.class::isInstance)) {
            builder.observer(OpenTelemetryVardeObserver.create(openTelemetry,
                config.headers().baggage().orElse(List.of()).stream().map(VardeProducer::header).toList()));
        }
    }
}
