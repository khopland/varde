package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.workflow.WorkflowObserver;
import io.github.khopland.varde.resilience.AdaptiveConcurrency;
import io.github.khopland.varde.resilience.CircuitBreaker;
import io.github.khopland.varde.resilience.DeadLetterGuard;
import io.github.khopland.varde.resilience.PrioritizingTaskLimiter;
import io.github.khopland.varde.resilience.RateLimit;

import io.micrometer.common.KeyValue;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ModuleObservabilityTest {

    @Test
    void micrometerAndObservationWorkflowObserversRecordMetricsAndSpans() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerWorkflowObserver metrics = new MicrometerWorkflowObserver(registry);
        UUID runId = UUID.randomUUID();

        metrics.onStepCompleted("orders", runId, "charge", WorkflowObserver.StepOutcome.SUCCEEDED, 5_000_000L);
        metrics.onStepCompleted("orders", runId, "charge", WorkflowObserver.StepOutcome.SKIPPED, 0L);
        metrics.onActivationCompleted("orders", runId, 1L, WorkflowObserver.ActivationOutcome.COMPLETED, 12_000_000L);

        assertThat(registry.get(MicrometerWorkflowObserver.ACTIVATIONS)
            .tag("workflow", "orders").tag("outcome", "completed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerWorkflowObserver.ACTIVATION_DURATION)
            .tag("workflow", "orders").tag("outcome", "completed").timer().count()).isEqualTo(1L);
        assertThat(registry.get(MicrometerWorkflowObserver.STEPS)
            .tag("workflow", "orders").tag("step", "charge").tag("outcome", "succeeded").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerWorkflowObserver.STEPS)
            .tag("workflow", "orders").tag("step", "charge").tag("outcome", "skipped").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(MicrometerWorkflowObserver.STEP_DURATION)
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
        ObservationWorkflowObserver obsObserver = new ObservationWorkflowObserver(obsRegistry);
        try (WorkflowObserver.Scope act = obsObserver.openActivationScope("orders", runId, 1L);
             WorkflowObserver.Scope step = obsObserver.openStepScope("orders", runId, "charge")) {
            assertThat(act).isNotNull();
            assertThat(step).isNotNull();
        }
        assertThat(started).containsExactly(
            ObservationWorkflowObserver.ACTIVATION_OBSERVATION,
            ObservationWorkflowObserver.STEP_OBSERVATION
        );
    }

    @Test
    void aThreadOfTheHandlerHasTheObservationOfTheTask() throws Exception {
        ObservationRegistry observations = ObservationRegistry.create();
        observations.observationConfig().observationHandler(_ -> true);
        ObservationVardeObserver observer = new ObservationVardeObserver(observations);
        List<Boolean> same = new java.util.concurrent.CopyOnWriteArrayList<>();
        try (var _ = observer.openExecutionScope(TestTask.of("t-1", "x"), java.util.Map.of())) {
            Observation task = observations.getCurrentObservation();
            assertThat(task).isNotNull();
            var context = observer.captureContext();
            Thread.ofVirtual().start(() -> {
                try (var _ = context.attach()) {
                    same.add(task.equals(observations.getCurrentObservation()));
                }
                same.add(observations.getCurrentObservation() == null);
            }).join();
        }
        assertThat(same).containsExactly(true, true);
        assertThat(observer.captureContext()).isSameAs(io.github.khopland.varde.VardeObserver.ContextSnapshot.NOOP);
    }

    @Test
    void spansAreNamedAsOpenTelemetryNamesThoseOfAQueue() {
        ObservationRegistry registry = ObservationRegistry.create();
        List<Observation.Context> stopped = new java.util.ArrayList<>();
        registry.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }

            @Override
            public void onStop(Observation.Context context) {
                stopped.add(context);
            }
        });
        new ObservationVardeObserver(registry).openPushScope("orders").close();

        Observation.Context push = stopped.getFirst();
        assertThat(push.getName()).isEqualTo("varde.push");
        assertThat(push.getContextualName()).isEqualTo("push orders");
        assertThat(push.getHighCardinalityKeyValues()).contains(
            KeyValue.of("messaging.system", "varde"),
            KeyValue.of("messaging.destination.name", "orders"),
            KeyValue.of("messaging.operation.name", "push"),
            KeyValue.of("messaging.operation.type", "send"));
        assertThat(push.getLowCardinalityKeyValues()).containsExactly(KeyValue.of("topic", "orders"));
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
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder().name("ac1").overloadWhen(_ -> true).build();
        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(8).name("lim1").build();
        new VardeResilienceMetrics(List.of(cb), List.of(rl), List.of(limiter), List.of(DeadLetterGuard.builder().name("guard1").build()),
            List.of(adaptive)).bindTo(registry);
        try (ExtensionHarness harness = ExtensionHarness.of(adaptive).topic("mail").start()) {
            harness.claim("mail", 10, 10);
            harness.run("mail", TestTask.of("k", "v"), _ -> Decision.retry(new IllegalStateException("overloaded")));
            assertThat(registry.get(VardeResilienceMetrics.ADAPTIVE_LIMIT).tag("limiter", "ac1").tag("topic", "mail").gauge().value())
                .isEqualTo(5.0);
            assertThat(registry.get(VardeResilienceMetrics.ADAPTIVE_CUTS).tag("limiter", "ac1").functionCounter().count()).isEqualTo(1.0);
        }

        cb.forceOpen("payments");
        assertThat(registry.get(VardeResilienceMetrics.CB_OPEN).tag("breaker", "cb1").gauge().value()).isEqualTo(1.0);
        assertThat(registry.get(VardeResilienceMetrics.CB_TRANSITIONS)
            .tag("breaker", "cb1").tag("topic", "payments").tag("from", "closed").tag("to", "open")
            .counter().count()).isEqualTo(1.0);
        assertThat(registry.get(VardeResilienceMetrics.GUARD_TRIPS).tag("guard", "guard1").functionCounter().count()).isZero();
        assertThat(registry.get(VardeResilienceMetrics.RL_PERMITS).tag("limiter", "rl1").gauge().value()).isEqualTo(10.0);
        assertThat(registry.get(VardeResilienceMetrics.LIMITER_MAX).tag("limiter", "lim1").gauge().value()).isEqualTo(8.0);
        assertThat(registry.get(VardeResilienceMetrics.LIMITER_AVAILABLE).tag("limiter", "lim1").gauge().value()).isEqualTo(8.0);
    }
}
