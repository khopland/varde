package io.github.khopland.varde.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class MicrometerVardeObserverEventTest {

    private static TaskEvent.Run run(String topic) {
        Instant now = Instant.now();
        return new TaskEvent.Run(topic, 1L, "k", 1, 0, now, now, null, null, Map.of(), Map.of());
    }

    private static double handled(SimpleMeterRegistry registry, String topic, String outcome) {
        var counter = registry.find("varde.tasks.handled").tag("topic", topic).tag("outcome", outcome).counter();
        return counter == null ? 0 : counter.count();
    }

    @Test
    void eventsMapOntoExistingMetersAndLostClaimGetsItsOwnOutcome() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(registry);
        String topic = "orders";
        TaskEvent.Run run = run(topic);

        observer.onEvent(new TaskEvent.Pushed(topic, 1L, "k", PushResult.Status.ENQUEUED, null, null));
        observer.onEvent(new TaskEvent.Claimed(topic, List.of(run)));
        observer.onEvent(new TaskEvent.Completed(run, Duration.ofMillis(5), Duration.ofMillis(1), null));
        observer.onEvent(new TaskEvent.DeadLettered(run, Duration.ofMillis(5), Duration.ofMillis(1),
            new IllegalStateException("x"), true, null));
        observer.onEvent(new TaskEvent.LostClaim(run, Duration.ofMillis(5), Duration.ofMillis(1),
            Decision.success(), new IllegalStateException("fenced")));

        assertThat(registry.find("varde.tasks.pushed").tag("status", "enqueued").counter().count()).isEqualTo(1);
        assertThat(registry.find("varde.tasks.claimed").tag("topic", topic).counter().count()).isEqualTo(1);
        assertThat(handled(registry, topic, "succeeded")).isEqualTo(1);
        assertThat(handled(registry, topic, "dead_letter")).isEqualTo(1);
        assertThat(handled(registry, topic, "lost_claim")).isEqualTo(1);
        assertThat(registry.get("varde.task.commit.duration").tag("topic", topic).timer().totalTime(TimeUnit.MILLISECONDS)).as("The lost one saved nothing").isEqualTo(2);
    }

    @Test
    void countsHowOftenTheNodeCameBackUnderANewId() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(registry);
        assertThat(registry.get("varde.node.rejoins").counter().count()).isZero();
        observer.onRejoin(1, 2);
        assertThat(registry.get("varde.node.rejoins").counter().count()).isEqualTo(1);
    }

    /** Producer-only nodes never heartbeat, so registering alive="true" eagerly would trigger VardeNoHeartbeats. */
    @Test
    void heartbeatTimersAreRegisteredLazilyOnFirstHeartbeat() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(registry);

        assertThat(registry.find("varde.heartbeat.duration").timers()).isEmpty();

        // First healthy heartbeat registers both alive="true" (1) and alive="false" (0) so first failures are seen
        observer.onHeartbeat(true, Duration.ofMillis(3));
        assertThat(registry.get("varde.heartbeat.duration").tag("alive", "true").timer().count()).isEqualTo(1L);
        assertThat(registry.get("varde.heartbeat.duration").tag("alive", "false").timer().count()).isEqualTo(0L);

        // Even if a worker's very first heartbeat fails, alive="true" is registered at 0 so VardeNoHeartbeats fires
        SimpleMeterRegistry failedFirst = new SimpleMeterRegistry();
        MicrometerVardeObserver failedObserver = new MicrometerVardeObserver(failedFirst);
        failedObserver.onHeartbeat(false, Duration.ofMillis(5));
        assertThat(failedFirst.get("varde.heartbeat.duration").tag("alive", "false").timer().count()).isEqualTo(1L);
        assertThat(failedFirst.get("varde.heartbeat.duration").tag("alive", "true").timer().count()).isEqualTo(0L);
    }

    @Test
    void stepScopeRecordsPerStepTimerForOkAndError() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(registry);

        try (var _ = observer.openStepScope("orders", "enrich")) {
            // ok path
        }
        try (var scope = observer.openStepScope("orders", "persist")) {
            scope.onError(new IllegalStateException("boom"));
        }

        assertThat(registry.get("varde.pipeline.step.duration")
            .tag("topic", "orders").tag("step", "enrich").tag("outcome", "ok").timer().count())
            .isEqualTo(1L);
        assertThat(registry.get("varde.pipeline.step.duration")
            .tag("topic", "orders").tag("step", "persist").tag("outcome", "error").timer().count())
            .isEqualTo(1L);
    }

    @Test
    void observationStepScopeEmitsStepObservationWithTopicAndStepTags() {
        java.util.List<io.micrometer.observation.Observation.Context> stopped =
            new java.util.concurrent.CopyOnWriteArrayList<>();
        io.micrometer.observation.ObservationRegistry obsRegistry =
            io.micrometer.observation.ObservationRegistry.create();
        obsRegistry.observationConfig().observationHandler(new io.micrometer.observation.ObservationHandler<>() {
            @Override
            public void onStop(io.micrometer.observation.Observation.Context context) {
                stopped.add(context);
            }

            @Override
            public boolean supportsContext(io.micrometer.observation.Observation.Context context) {
                return true;
            }
        });
        ObservationVardeObserver observer = new ObservationVardeObserver(obsRegistry);
        IllegalStateException boom = new IllegalStateException("boom");

        try (var _ = observer.openStepScope("orders", "enrich")) {
            // ok
        }
        try (var scope = observer.openStepScope("orders", "persist")) {
            scope.onError(boom);
        }

        assertThat(stopped).hasSize(2);
        assertThat(stopped.get(0).getName()).isEqualTo(ObservationVardeObserver.STEP_OBSERVATION);
        assertThat(stopped.get(0).getLowCardinalityKeyValue("topic").getValue()).isEqualTo("orders");
        assertThat(stopped.get(0).getLowCardinalityKeyValue("step").getValue()).isEqualTo("enrich");
        assertThat(stopped.get(0).getError()).isNull();
        assertThat(stopped.get(1).getLowCardinalityKeyValue("step").getValue()).isEqualTo("persist");
        assertThat(stopped.get(1).getError()).isSameAs(boom);
    }
}
