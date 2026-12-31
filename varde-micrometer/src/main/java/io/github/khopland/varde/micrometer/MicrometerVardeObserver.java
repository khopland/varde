package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;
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
    private final Counter rejoinCounter;

    public MicrometerVardeObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.promotedCounter = registry.counter("varde.housekeep.promoted");
        this.expiredTtlCounter = registry.counter("varde.housekeep.expired_ttl");
        this.requeuedCounter = registry.counter("varde.housekeep.requeued");
        this.rejoinCounter = registry.counter("varde.node.rejoins");
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        String prevTopic = MDC.get(MDC_TOPIC);
        String prevId = MDC.get(MDC_TASK_ID);
        String prevIdent = MDC.get(MDC_IDENTIFIER);
        MDC.put(MDC_TOPIC, task.topic());
        MDC.put(MDC_TASK_ID, ObserverSupport.taskIdValue(task));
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
        MDC.put(MDC_BATCH_SIZE, ObserverSupport.batchSizeValue(tasks));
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
                    String outcome = ObserverSupport.stepOutcomeTag(errored);
                    timers.computeIfAbsent("step:" + topic + ":" + stepName + ":" + outcome, _ ->
                        Timer.builder("varde.pipeline.step.duration")
                            .tag(ObserverSupport.TAG_TOPIC, topic)
                            .tag(ObserverSupport.TAG_STEP, stepName)
                            .tag(ObserverSupport.TAG_OUTCOME, outcome)
                            .register(registry)
                    ).record(ObserverSupport.nonNegativeDuration(System.nanoTime() - startNanos));
                } finally {
                    restoreMdc(MDC_STEP, prevStep);
                }
            }
        };
    }

    /** Records {@code varde.queue.wait} (push to claim) once per claimed task, whatever kind of handler runs it. */
    private void recordQueueWait(TaskEvent.Claimed claimed) {
        for (TaskEvent.Run run : claimed.runs()) {
            String attempt = ObserverSupport.attemptTag(run.failures());
            timers.computeIfAbsent("wait:" + run.topic() + ":" + attempt, _ ->
                Timer.builder("varde.queue.wait")
                    .tag(ObserverSupport.TAG_TOPIC, run.topic())
                    .tag(ObserverSupport.TAG_ATTEMPT, attempt)
                    .register(registry)
            ).record(run.sincePush());
        }
    }

    @Override
    public void onEvent(TaskEvent event) {
        switch (event) {
            case TaskEvent.Pushed pushed -> recordPush(pushed.topic(), pushed.status());
            case TaskEvent.Claimed claimed -> {
                recordQueueWait(claimed);
                recordClaim(claimed.topic(), claimed.runs().size());
            }
            case TaskEvent.Outcome outcome -> {
                recordOutcome(outcome.topic(), ObserverSupport.outcomeTag(outcome), outcome.handlerDuration());
                if (!(outcome instanceof TaskEvent.LostClaim)) { // which saved nothing
                    recordCommit(outcome.topic(), outcome.commitDuration());
                }
            }
        }
    }

    private void recordPush(String topic, PushResult.Status status) {
        String statusTag = ObserverSupport.pushStatusTag(status);
        counters.computeIfAbsent("push:" + topic + ":" + statusTag, _ ->
            Counter.builder("varde.tasks.pushed")
                .tag(ObserverSupport.TAG_TOPIC, topic)
                .tag(ObserverSupport.TAG_STATUS, statusTag)
                .register(registry)
        ).increment();
    }

    private void recordClaim(String topic, int count) {
        counters.computeIfAbsent("claim:" + topic, _ ->
            Counter.builder("varde.tasks.claimed")
                .tag(ObserverSupport.TAG_TOPIC, topic)
                .register(registry)
        ).increment(count);
    }

    private Timer heartbeatTimer(boolean alive) {
        return timers.computeIfAbsent("heartbeat:" + alive, _ ->
            Timer.builder("varde.heartbeat.duration")
                .tag(ObserverSupport.TAG_ALIVE, Boolean.toString(alive))
                .register(registry)
        );
    }

    @Override
    public void onHeartbeat(boolean alive, Duration duration) {
        // Register both tags on the first heartbeat so worker nodes expose alive="true" even if their first
        // heartbeat fails (for VardeNoHeartbeats) and alive="false" starts at 0 (so the first failure is seen by
        // increase()), while producer-only nodes (which never heartbeat) emit neither series.
        heartbeatTimer(true);
        heartbeatTimer(false);
        heartbeatTimer(alive).record(duration);
    }

    @Override
    public void onRejoin(long lostNodeId, long nodeId) {
        rejoinCounter.increment();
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
                .tag(ObserverSupport.TAG_TOPIC, topic)
                .tag(ObserverSupport.TAG_OUTCOME, outcome)
                .register(registry)
        ).increment();
        timers.computeIfAbsent("dur:" + key, _ ->
            Timer.builder("varde.task.duration")
                .tag(ObserverSupport.TAG_TOPIC, topic)
                .tag(ObserverSupport.TAG_OUTCOME, outcome)
                .register(registry)
        ).record(duration);
    }

    /** Time of the transaction that saved the outcome, with the commit hooks and follow-up pushes. */
    private void recordCommit(String topic, Duration duration) {
        timers.computeIfAbsent("commit:" + topic, _ ->
            Timer.builder("varde.task.commit.duration")
                .tag(ObserverSupport.TAG_TOPIC, topic)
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
