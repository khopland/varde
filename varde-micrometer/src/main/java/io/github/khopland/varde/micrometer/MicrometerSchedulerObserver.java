package io.github.khopland.varde.micrometer;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.recurring.SchedulerObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Micrometer metrics implementation of {@link SchedulerObserver} recording recurring schedule
 * fires ({@code varde.recurring.fires}), fire durations ({@code varde.recurring.fire.duration}),
 * and fire failures ({@code varde.recurring.fire.failures}).
 */
public final class MicrometerSchedulerObserver implements SchedulerObserver {

    public static final String FIRES = "varde.recurring.fires";
    public static final String FIRE_DURATION = "varde.recurring.fire.duration";
    public static final String FIRE_FAILURES = "varde.recurring.fire.failures";

    private final MeterRegistry registry;
    private final Map<String, Timer> timers = new ConcurrentHashMap<>();
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();

    public MicrometerSchedulerObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {
        String manualTag = Boolean.toString(manual);

        timers.computeIfAbsent("dur:" + scheduleName + ":" + topicName + ":" + manualTag, _ ->
            Timer.builder(FIRE_DURATION)
                .description("Wall-clock duration of a recurring schedule fire")
                .tag(ObserverSupport.TAG_SCHEDULE, scheduleName)
                .tag(ObserverSupport.TAG_TOPIC, topicName)
                .tag(ObserverSupport.TAG_MANUAL, manualTag)
                .register(registry)
        ).record(ObserverSupport.nonNegativeDuration(durationNanos));

        counters.computeIfAbsent("fire:" + scheduleName + ":" + topicName + ":" + manualTag, _ ->
            Counter.builder(FIRES)
                .description("Number of recurring schedule fires")
                .tag(ObserverSupport.TAG_SCHEDULE, scheduleName)
                .tag(ObserverSupport.TAG_TOPIC, topicName)
                .tag(ObserverSupport.TAG_MANUAL, manualTag)
                .register(registry)
        ).increment();
    }

    @Override
    public void onFireFailed(String scheduleName, String topicName, Throwable error, long durationNanos) {
        counters.computeIfAbsent("fail:" + scheduleName + ":" + topicName, _ ->
            Counter.builder(FIRE_FAILURES)
                .description("Number of recurring schedule fire failures")
                .tag(ObserverSupport.TAG_SCHEDULE, scheduleName)
                .tag(ObserverSupport.TAG_TOPIC, topicName)
                .register(registry)
        ).increment();
    }
}
