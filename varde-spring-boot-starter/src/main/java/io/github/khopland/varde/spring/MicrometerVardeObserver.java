package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.VardeObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.MDC;

/**
 * Micrometer metrics implementation of {@link VardeObserver} with cached meter handles (L8),
 * queue-wait latency timing, and task MDC enrichment.
 */
public final class MicrometerVardeObserver implements VardeObserver {

    public static final String MDC_TOPIC = "varde.topic";
    public static final String MDC_TASK_ID = "varde.task.id";
    public static final String MDC_IDENTIFIER = "varde.task.identifier";

    private final MeterRegistry registry;
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();
    private final Map<String, Timer> timers = new ConcurrentHashMap<>();
    private final Counter promotedCounter;
    private final Counter expiredTtlCounter;
    private final Counter requeuedCounter;
    private final Timer heartbeatAliveTimer;
    private final Timer heartbeatFailedTimer;

    public MicrometerVardeObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.promotedCounter = registry.counter("varde.housekeep.promoted");
        this.expiredTtlCounter = registry.counter("varde.housekeep.expired_ttl");
        this.requeuedCounter = registry.counter("varde.housekeep.requeued");
        this.heartbeatAliveTimer = Timer.builder("varde.heartbeat.duration").tag("alive", "true").register(registry);
        this.heartbeatFailedTimer = Timer.builder("varde.heartbeat.duration").tag("alive", "false").register(registry);
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        Duration wait = Duration.between(task.createdAt(), Instant.now());
        if (wait.isNegative()) {
            wait = Duration.ZERO;
        }
        String attempt = task.failures() == 0 ? "first" : "retry";
        timers.computeIfAbsent("wait:" + task.topic() + ":" + attempt, _ ->
            Timer.builder("varde.queue.wait")
                .tag("topic", task.topic())
                .tag("attempt", attempt)
                .register(registry)
        ).record(wait);

        String prevTopic = MDC.get(MDC_TOPIC);
        String prevId = MDC.get(MDC_TASK_ID);
        String prevIdent = MDC.get(MDC_IDENTIFIER);
        MDC.put(MDC_TOPIC, task.topic());
        MDC.put(MDC_TASK_ID, Long.toString(task.id()));
        MDC.put(MDC_IDENTIFIER, task.identifier());
        return () -> {
            restoreMdc(MDC_TOPIC, prevTopic);
            restoreMdc(MDC_TASK_ID, prevId);
            restoreMdc(MDC_IDENTIFIER, prevIdent);
        };
    }

    /**
     * Forwards to the per-topic callbacks and also counts {@link TaskEvent.LostClaim} (a decision
     * that never committed) under {@code outcome=lost_claim}, which has no per-topic callback.
     */
    @Override
    public void onEvent(TaskEvent event) {
        if (event instanceof TaskEvent.LostClaim lost) {
            recordOutcome(lost.topic(), "lost_claim", lost.handlerDuration());
            return;
        }
        VardeObserver.super.onEvent(event);
    }

    @Override
    public void onPush(String topic, PushResult.Status status) {
        String statusTag = status.name().toLowerCase(Locale.ROOT);
        counters.computeIfAbsent("push:" + topic + ":" + statusTag, _ ->
            Counter.builder("varde.tasks.pushed")
                .tag("topic", topic)
                .tag("status", statusTag)
                .register(registry)
        ).increment();
    }

    @Override
    public void onClaim(String topic, int count) {
        counters.computeIfAbsent("claim:" + topic, _ ->
            Counter.builder("varde.tasks.claimed")
                .tag("topic", topic)
                .register(registry)
        ).increment(count);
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
    public void onFiltered(String topic, Duration handlerDuration) {
        recordOutcome(topic, "filtered", handlerDuration);
    }

    @Override
    public void onHeartbeat(boolean alive, Duration duration) {
        (alive ? heartbeatAliveTimer : heartbeatFailedTimer).record(duration);
    }

    @Override
    public void onHousekeep(int promoted, int expiredTtl, int requeued) {
        if (promoted > 0) {
            promotedCounter.increment(promoted);
        }
        if (expiredTtl > 0) {
            expiredTtlCounter.increment(expiredTtl);
        }
        if (requeued > 0) {
            requeuedCounter.increment(requeued);
        }
    }

    private void recordOutcome(String topic, String outcome, Duration duration) {
        String key = outcome + ":" + topic;
        counters.computeIfAbsent("handled:" + key, _ ->
            Counter.builder("varde.tasks.handled")
                .tag("topic", topic)
                .tag("outcome", outcome)
                .register(registry)
        ).increment();
        timers.computeIfAbsent("dur:" + key, _ ->
            Timer.builder("varde.task.duration")
                .tag("topic", topic)
                .tag("outcome", outcome)
                .register(registry)
        ).record(duration);
    }

    private static void restoreMdc(String key, @org.jspecify.annotations.Nullable String previous) {
        if (previous == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, previous);
        }
    }
}
