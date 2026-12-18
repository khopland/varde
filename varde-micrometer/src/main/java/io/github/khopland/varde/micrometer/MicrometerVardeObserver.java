package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;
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
import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

/**
 * Micrometer metrics implementation of {@link VardeObserver} with cached meter handles (L8),
 * queue-wait latency timing (recorded when tasks are claimed), and task MDC enrichment.
 */
public final class MicrometerVardeObserver implements VardeObserver {

    public static final String MDC_TOPIC = "varde.topic";
    public static final String MDC_TASK_ID = "varde.task.id";
    public static final String MDC_IDENTIFIER = "varde.task.identifier";
    public static final String MDC_BATCH_SIZE = "varde.batch.size";
    public static final String MDC_STEP = "varde.step";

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
     * Puts the topic and batch size in the MDC for the whole batch call. Task id and identifier are
     * left out (there is more than one); {@link Task#openScope()} adds them per task without
     * clearing {@value #MDC_BATCH_SIZE}.
     */
    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        String prevTopic = MDC.get(MDC_TOPIC);
        String prevId = MDC.get(MDC_TASK_ID);
        String prevIdent = MDC.get(MDC_IDENTIFIER);
        String prevBatch = MDC.get(MDC_BATCH_SIZE);
        MDC.put(MDC_TOPIC, topic);
        MDC.remove(MDC_TASK_ID);
        MDC.remove(MDC_IDENTIFIER);
        MDC.put(MDC_BATCH_SIZE, Integer.toString(tasks.size()));
        return () -> {
            restoreMdc(MDC_TOPIC, prevTopic);
            restoreMdc(MDC_TASK_ID, prevId);
            restoreMdc(MDC_IDENTIFIER, prevIdent);
            restoreMdc(MDC_BATCH_SIZE, prevBatch);
        };
    }

    @Override
    public Scope openStepScope(String topic, String stepName) {
        String prevStep = MDC.get(MDC_STEP);
        MDC.put(MDC_STEP, stepName);
        long startNanos = System.nanoTime();
        return new Scope() {
            private boolean errored;

            @Override
            public void onError(Throwable error) {
                errored = true;
            }

            @Override
            public void close() {
                try {
                    String outcome = errored ? "error" : "ok";
                    timers.computeIfAbsent("step:" + topic + ":" + stepName + ":" + outcome, _ ->
                        Timer.builder("varde.pipeline.step.duration")
                            .tag("topic", topic)
                            .tag("step", stepName)
                            .tag("outcome", outcome)
                            .register(registry)
                    ).record(Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)));
                } finally {
                    restoreMdc(MDC_STEP, prevStep);
                }
            }
        };
    }

    /** Records {@code varde.queue.wait} (push to claim) once per claimed task, whatever kind of handler runs it. */
    private void recordQueueWait(TaskEvent.Claimed claimed) {
        for (TaskEvent.Run run : claimed.runs()) {
            String attempt = run.failures() == 0 ? "first" : "retry";
            timers.computeIfAbsent("wait:" + run.topic() + ":" + attempt, _ ->
                Timer.builder("varde.queue.wait")
                    .tag("topic", run.topic())
                    .tag("attempt", attempt)
                    .register(registry)
            ).record(run.sincePush());
        }
    }

    /**
     * Forwards to the per-topic callbacks and also records {@link TaskEvent.LostClaim} under
     * {@code outcome=lost_claim} and {@link TaskEvent.Cancelled} under {@code outcome=cancelled}.
     */
    @Override
    public void onEvent(TaskEvent event) {
        if (event instanceof TaskEvent.LostClaim lost) {
            recordOutcome(lost.topic(), "lost_claim", lost.handlerDuration());
            return;
        }
        if (event instanceof TaskEvent.Cancelled cancelled) {
            recordOutcome(cancelled.topic(), "cancelled", cancelled.handlerDuration());
            return;
        }
        if (event instanceof TaskEvent.Claimed claimed) {
            recordQueueWait(claimed);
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
    public void onSuspend(String topic, Duration handlerDuration) {
        recordOutcome(topic, "suspended", handlerDuration);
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

    private static void restoreMdc(String key, @Nullable String previous) {
        if (previous == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, previous);
        }
    }
}
