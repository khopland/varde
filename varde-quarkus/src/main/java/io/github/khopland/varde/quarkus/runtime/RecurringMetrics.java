package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.micrometer.MicrometerSchedulerObserver;
import io.github.khopland.varde.recurring.SchedulerObserver;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.inject.Singleton;

/** Metrics of schedules. */
@Singleton
public final class RecurringMetrics implements ObserverSource<SchedulerObserver> {
    private final MeterRegistry registry;

    RecurringMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void addTo(List<SchedulerObserver> observers) {
        if (observers.stream().noneMatch(MicrometerSchedulerObserver.class::isInstance)) {
            observers.add(new MicrometerSchedulerObserver(registry));
        }
    }
}
