package io.github.khopland.varde.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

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
        observer.onEvent(new TaskEvent.Completed(run, Duration.ofMillis(5), Duration.ofMillis(1)));
        observer.onEvent(new TaskEvent.DeadLettered(run, Duration.ofMillis(5), Duration.ofMillis(1),
            new IllegalStateException("x"), true));
        observer.onEvent(new TaskEvent.LostClaim(run, Duration.ofMillis(5), Duration.ofMillis(1),
            Decision.success(), new IllegalStateException("fenced")));

        assertThat(registry.find("varde.tasks.pushed").tag("status", "enqueued").counter().count()).isEqualTo(1);
        assertThat(registry.find("varde.tasks.claimed").tag("topic", topic).counter().count()).isEqualTo(1);
        assertThat(handled(registry, topic, "succeeded")).isEqualTo(1);
        assertThat(handled(registry, topic, "dead_letter")).isEqualTo(1);
        assertThat(handled(registry, topic, "lost_claim")).isEqualTo(1);
    }
}
