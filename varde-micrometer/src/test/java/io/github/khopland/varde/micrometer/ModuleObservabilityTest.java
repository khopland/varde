package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import io.github.khopland.varde.flow.FlowObserver;
import io.github.khopland.varde.resilience.CircuitBreaker;
import io.github.khopland.varde.resilience.PrioritizingTaskLimiter;
import io.github.khopland.varde.resilience.RateLimit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ModuleObservabilityTest {

    @Test
    void micrometerAndObservationFlowObserversRecordMetricsAndSpans() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerFlowObserver metrics = new MicrometerFlowObserver(registry);
        UUID runId = UUID.randomUUID();

        metrics.onStepCompleted("orders", runId, "charge", FlowObserver.StepOutcome.SUCCEEDED, 5_000_000L);
        metrics.onStepCompleted("orders", runId, "charge", FlowObserver.StepOutcome.REPLAYED, 0L);
        metrics.onActivationCompleted("orders", runId, 1L, FlowObserver.ActivationOutcome.COMPLETED, 12_000_000L);

        assertThat(registry.get(MicrometerFlowObserver.ACTIVATIONS)
            .tag("workflow", "orders").tag("outcome", "completed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerFlowObserver.ACTIVATION_DURATION)
            .tag("workflow", "orders").tag("outcome", "completed").timer().count()).isEqualTo(1L);
        assertThat(registry.get(MicrometerFlowObserver.STEPS)
            .tag("workflow", "orders").tag("step", "charge").tag("outcome", "succeeded").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerFlowObserver.STEPS)
            .tag("workflow", "orders").tag("step", "charge").tag("outcome", "replayed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerFlowObserver.STEP_DURATION)
            .tag("workflow", "orders").tag("step", "charge").tag("outcome", "succeeded").timer().count()).isEqualTo(1L);

        ObservationRegistry obsRegistry = ObservationRegistry.create();
        List<String> started = new java.util.ArrayList<>();
        obsRegistry.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }

            @Override
            public void onStart(Observation.Context context) {
                started.add(context.getName());
            }
        });
        ObservationFlowObserver obsObserver = new ObservationFlowObserver(obsRegistry);
        try (FlowObserver.Scope act = obsObserver.openActivationScope("orders", runId, 1L);
             FlowObserver.Scope step = obsObserver.openStepScope("orders", runId, "charge")) {
            assertThat(act).isNotNull();
            assertThat(step).isNotNull();
        }
        assertThat(started).containsExactly(
            ObservationFlowObserver.ACTIVATION_OBSERVATION,
            ObservationFlowObserver.STEP_OBSERVATION
        );
    }

    @Test
    void micrometerSchedulerObserverAndResilienceMetricsBindMeters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerSchedulerObserver sched = new MicrometerSchedulerObserver(registry);
        sched.onFired("nightly", "reports", false, 3_000_000L);
        sched.onFireFailed("nightly", "reports", new RuntimeException("boom"), 1_000_000L);

        assertThat(registry.get(MicrometerSchedulerObserver.FIRES)
            .tag("schedule", "nightly").tag("topic", "reports").tag("manual", "false").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerSchedulerObserver.FIRE_DURATION)
            .tag("schedule", "nightly").tag("topic", "reports").tag("manual", "false").timer().count()).isEqualTo(1L);
        assertThat(registry.get(MicrometerSchedulerObserver.FIRE_FAILURES)
            .tag("schedule", "nightly").tag("topic", "reports").counter().count()).isEqualTo(1.0);

        CircuitBreaker cb = CircuitBreaker.builder().name("cb1").build();
        RateLimit rl = RateLimit.builder(10, Duration.ofSeconds(1)).name("rl1").build();
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(8).name("lim1").build();
        new VardeResilienceMetrics(List.of(cb), List.of(rl), List.of(limiter)).bindTo(registry);

        cb.forceOpen("payments");
        assertThat(registry.get(VardeResilienceMetrics.CB_OPEN).tag("breaker", "cb1").gauge().value()).isEqualTo(1.0);
        assertThat(registry.get(VardeResilienceMetrics.CB_TRANSITIONS)
            .tag("breaker", "cb1").tag("topic", "payments").tag("from", "closed").tag("to", "open")
            .counter().count()).isEqualTo(1.0);
        assertThat(registry.get(VardeResilienceMetrics.RL_PERMITS).tag("limiter", "rl1").gauge().value()).isEqualTo(10.0);
        assertThat(registry.get(VardeResilienceMetrics.LIMITER_MAX).tag("limiter", "lim1").gauge().value()).isEqualTo(8.0);
        assertThat(registry.get(VardeResilienceMetrics.LIMITER_AVAILABLE).tag("limiter", "lim1").gauge().value()).isEqualTo(8.0);
    }
}
