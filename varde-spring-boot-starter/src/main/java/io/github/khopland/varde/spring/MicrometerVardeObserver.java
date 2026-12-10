package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.Locale;
import java.util.Objects;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.VardeObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Micrometer metrics implementation of {@link VardeObserver}.
 */
public final class MicrometerVardeObserver implements VardeObserver {

    private final MeterRegistry registry;

    public MicrometerVardeObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void onPush(String topic, PushResult.Status status) {
        Counter.builder("varde.tasks.pushed")
            .tag("topic", topic)
            .tag("status", status.name().toLowerCase(Locale.ROOT))
            .register(registry)
            .increment();
    }

    @Override
    public void onClaim(String topic, int count) {
        Counter.builder("varde.tasks.claimed")
            .tag("topic", topic)
            .register(registry)
            .increment(count);
    }

    @Override
    public void onComplete(String topic, Duration handlerDuration) {
        recordOutcome(topic, "succeeded", handlerDuration);
    }

    @Override
    public void onRetry(String topic, Duration handlerDuration) {
        recordOutcome(topic, "retry", handlerDuration);
    }

    @Override
    public void onDeadLetter(String topic, Duration handlerDuration) {
        recordOutcome(topic, "dead_letter", handlerDuration);
    }

    @Override
    public void onLater(String topic, Duration handlerDuration) {
        recordOutcome(topic, "later", handlerDuration);
    }

    @Override
    public void onHeartbeat(boolean alive, Duration duration) {
        Timer.builder("varde.heartbeat.duration")
            .tag("alive", Boolean.toString(alive))
            .register(registry)
            .record(duration);
    }

    @Override
    public void onHousekeep(int promoted, int expiredTtl, int requeued) {
        if (promoted > 0) {
            registry.counter("varde.housekeep.promoted").increment(promoted);
        }
        if (expiredTtl > 0) {
            registry.counter("varde.housekeep.expired_ttl").increment(expiredTtl);
        }
        if (requeued > 0) {
            registry.counter("varde.housekeep.requeued").increment(requeued);
        }
    }

    private void recordOutcome(String topic, String outcome, Duration duration) {
        Counter.builder("varde.tasks.handled")
            .tag("topic", topic)
            .tag("outcome", outcome)
            .register(registry)
            .increment();
        Timer.builder("varde.task.duration")
            .tag("topic", topic)
            .tag("outcome", outcome)
            .register(registry)
            .record(duration);
    }
}
