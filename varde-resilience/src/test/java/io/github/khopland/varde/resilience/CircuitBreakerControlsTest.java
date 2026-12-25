package io.github.khopland.varde.resilience;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.resilience.CircuitBreaker.State;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CircuitBreakerControlsTest {

    private static final String TOPIC = "cb-ctrl";

    @Test
    void stateChangeListenerAndManualControlsWork() {
        List<String> transitions = new ArrayList<>();
        CircuitBreaker cb = CircuitBreaker.builder()
            .name("payments-cb")
            .failureThreshold(2)
            .openDuration(Duration.ofSeconds(30))
            .onStateChange((name, topic, from, to) -> transitions.add(name + ":" + topic + ":" + from + "->" + to))
            .build();

        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(TOPIC).start()) {
            h.run(TOPIC, TestTask.of("1", "x"), _ -> Decision.retry(new IOException("err")));
            assertThat(cb.state(TOPIC)).isEqualTo(State.CLOSED);
            // Closing it clears consecutive failures even while CLOSED
            assertThat(cb.forceClose(TOPIC)).isFalse();
            h.run(TOPIC, TestTask.of("2", "x"), _ -> Decision.retry(new IOException("err")));
            assertThat(cb.state(TOPIC)).isEqualTo(State.CLOSED);
            assertThat(transitions).isEmpty();

            // Force open -> OPEN
            assertThat(cb.forceOpen(TOPIC, Duration.ofSeconds(10))).isTrue();
            assertThat(cb.forceOpen(TOPIC, Duration.ofSeconds(10))).isFalse();
            assertThat(cb.state(TOPIC)).isEqualTo(State.OPEN);
            assertThat(cb.states()).containsEntry(TOPIC, State.OPEN);
            assertThat(h.claim(TOPIC, 5, 5).deferred()).isTrue();

            // Advance past open duration -> HALF_OPEN on claim
            h.advanceClock(Duration.ofSeconds(11));
            assertThat(h.claim(TOPIC, 5, 5).claimed()).isEqualTo(1);
            assertThat(cb.state(TOPIC)).isEqualTo(State.HALF_OPEN);

            // Force close -> CLOSED
            assertThat(cb.forceClose(TOPIC)).isTrue();
            assertThat(cb.forceClose(TOPIC)).isFalse();
            assertThat(cb.state(TOPIC)).isEqualTo(State.CLOSED);

            assertThat(transitions).containsExactly(
                "payments-cb:cb-ctrl:CLOSED->OPEN",
                "payments-cb:cb-ctrl:OPEN->HALF_OPEN",
                "payments-cb:cb-ctrl:HALF_OPEN->CLOSED"
            );
        }
    }

    @Test
    void rateLimitAndLimiterExposeDeferralAndWaitingCounts() {
        RateLimit rl = RateLimit.builder(1, Duration.ofSeconds(10)).name("rl-test").build();
        try (ExtensionHarness h = ExtensionHarness.of(rl).topic(TOPIC).start()) {
            assertThat(h.claim(TOPIC, 1, 1).claimed()).isEqualTo(1);
            assertThat(rl.deferredCount()).isZero();
            assertThat(h.claim(TOPIC, 1, 1).deferred()).isTrue();
            assertThat(rl.deferredCount()).isEqualTo(1L);
            assertThat(rl.gatedTopics()).contains(TOPIC);
        }

        PrioritizingTaskLimiter limiter = PrioritizingTaskLimiter.builder(1).name("lim-test").build();
        try (ExtensionHarness h = ExtensionHarness.of(limiter).topic("t1").topic("t2").start()) {
            assertThat(h.claim("t1", 1, 1).claimed()).isEqualTo(1);
            assertThat(limiter.inUsePermits()).isEqualTo(1);
            assertThat(limiter.waitingTopicCount()).isZero();
            assertThat(h.claim("t2", 1, 1).deferred()).isTrue();
            assertThat(limiter.waitingTopicCount()).isEqualTo(1);
            assertThat(limiter.deferredCount()).isEqualTo(1L);
        }
    }

    @Test
    void aTaskThatWasRunningDoesNotCloseACircuitThatWasForcedOpen() {
        CircuitBreaker cb = CircuitBreaker.builder().failureThreshold(2).openDuration(Duration.ofSeconds(30)).build();
        try (ExtensionHarness h = ExtensionHarness.of(cb).topic(TOPIC).start()) {
            h.run(TOPIC, TestTask.of("1", "x"), _ -> {
                cb.forceOpen(TOPIC, Duration.ofMinutes(10));
                return Decision.success();
            });
            assertThat(cb.state(TOPIC)).isEqualTo(State.OPEN);
            h.advanceClock(Duration.ofMinutes(9));
            assertThat(h.claim(TOPIC, 5, 5).deferred()).isTrue();

            // Then it probes as after any other failure
            h.advanceClock(Duration.ofMinutes(2));
            assertThat(h.claim(TOPIC, 5, 5).claimed()).isEqualTo(1);
            h.run(TOPIC, TestTask.of("2", "x"), _ -> Decision.success());
            assertThat(cb.state(TOPIC)).isEqualTo(State.CLOSED);
        }
    }
}
