package io.github.khopland.varde.spring;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import static org.assertj.core.api.Assertions.assertThat;

/** Batch scopes and claim-time queue wait in the Micrometer and Observation observers. */
class BatchObserverSpringTest {

    private final List<Task<String>> tasks = List.of(TestTask.of("a", "x"), TestTask.of("b", "y"));

    @AfterEach
    void clear() {
        MDC.clear();
    }

    @Test
    void queueWaitIsRecordedOncePerClaimedTaskFromTheClaimEvent() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(registry);
        Instant claimedAt = Instant.parse("2026-01-01T00:00:10Z");

        observer.onEvent(new TaskEvent.Claimed("orders", List.of(
            run("orders", 1, 0, claimedAt.minusSeconds(4), claimedAt),
            run("orders", 2, 0, claimedAt.minusSeconds(2), claimedAt),
            run("orders", 3, 1, claimedAt.minusSeconds(1), claimedAt))));

        var first = registry.get("varde.queue.wait").tag("topic", "orders").tag("attempt", "first").timer();
        assertThat(first.count()).isEqualTo(2);
        assertThat(first.totalTime(TimeUnit.SECONDS)).isEqualTo(6.0);
        assertThat(registry.get("varde.queue.wait").tag("attempt", "retry").timer().count()).isEqualTo(1);
        // the claim counter still comes from the per-topic callback
        assertThat(registry.get("varde.tasks.claimed").counter().count()).isEqualTo(3.0);

        // opening a scope no longer records wait, so a Pipeline task scope cannot double count
        observer.openExecutionScope(tasks.getFirst(), Map.of()).close();
        assertThat(first.count()).isEqualTo(2);
    }

    @Test
    void micrometerBatchScopeSetsTopicAndBatchSizeButNoTaskId() {
        MicrometerVardeObserver observer = new MicrometerVardeObserver(new SimpleMeterRegistry());
        MDC.put(MicrometerVardeObserver.MDC_TASK_ID, "outer");

        try (VardeObserver.Scope _ = observer.openBatchExecutionScope("orders", tasks, List.of(Map.of(), Map.of()))) {
            assertThat(MDC.get(MicrometerVardeObserver.MDC_TOPIC)).isEqualTo("orders");
            assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isEqualTo("2");
            assertThat(MDC.get(MicrometerVardeObserver.MDC_TASK_ID)).isNull();
            try (VardeObserver.Scope _ = observer.openExecutionScope(tasks.getFirst(), Map.of())) {
                assertThat(MDC.get(MicrometerVardeObserver.MDC_TASK_ID)).isEqualTo(Long.toString(tasks.getFirst().id()));
                assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isEqualTo("2");
            }
            assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isEqualTo("2");
        }

        assertThat(MDC.get(MicrometerVardeObserver.MDC_TOPIC)).isNull();
        assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isNull();
        assertThat(MDC.get(MicrometerVardeObserver.MDC_TASK_ID)).isEqualTo("outer");
    }

    @Test
    void micrometerStepScopeSetsAndRestoresStepMdc() {
        MicrometerVardeObserver observer = new MicrometerVardeObserver(new SimpleMeterRegistry());
        MDC.put(MicrometerVardeObserver.MDC_STEP, "outer");

        try (VardeObserver.Scope _ = observer.openStepScope("orders", "enrich")) {
            assertThat(MDC.get(MicrometerVardeObserver.MDC_STEP)).isEqualTo("enrich");
            try (VardeObserver.Scope _ = observer.openStepScope("orders", "inner")) {
                assertThat(MDC.get(MicrometerVardeObserver.MDC_STEP)).isEqualTo("inner");
            }
            assertThat(MDC.get(MicrometerVardeObserver.MDC_STEP)).isEqualTo("enrich");
        }

        assertThat(MDC.get(MicrometerVardeObserver.MDC_STEP)).isEqualTo("outer");
    }

    @Test
    void observationBatchScopeContinuesASharedTraceAndStartsFreshOtherwise() {
        List<Observation.Context> started = new CopyOnWriteArrayList<>();
        ObservationRegistry registry = ObservationRegistry.create();
        registry.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public void onStart(Observation.Context context) {
                started.add(context);
            }

            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }
        });
        ObservationVardeObserver observer = new ObservationVardeObserver(registry);
        Map<String, String> shared = Map.of("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");

        observer.openBatchExecutionScope("orders", tasks, List.of(shared, shared)).close();
        observer.openBatchExecutionScope("orders", tasks, List.of(shared, Map.of("traceparent", "other"))).close();

        assertThat(started).hasSize(2);
        assertThat(started).allSatisfy(c -> assertThat(c.getName()).isEqualTo(ObservationVardeObserver.BATCH_OBSERVATION));
        assertThat(started.get(0)).isInstanceOf(ObservationVardeObserver.ReceiveContext.class);
        assertThat(((ObservationVardeObserver.ReceiveContext) started.get(0)).getCarrier()).isEqualTo(shared);
        assertThat(started.get(1)).isNotInstanceOf(ObservationVardeObserver.ReceiveContext.class);
        assertThat(started.get(0).getHighCardinalityKeyValue("batch.size").getValue()).isEqualTo("2");
    }

    private static TaskEvent.Run run(String topic, long id, int failures, Instant createdAt, Instant claimedAt) {
        return new TaskEvent.Run(topic, id, "id-" + id, 1, failures, createdAt, claimedAt, null, null, Map.of(), Map.of());
    }
}
