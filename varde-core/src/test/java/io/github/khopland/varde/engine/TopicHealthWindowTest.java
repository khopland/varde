package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.engine.TopicHealthWindow.Counts;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class TopicHealthWindowTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void addsUpWhatHappenedWithinTheWindow() {
        TopicHealthWindow window = new TopicHealthWindow(Duration.ofMinutes(1)); // buckets of a second
        assertThat(window.snapshot(NOW)).isEqualTo(Counts.ZERO);
        window.record(NOW, 3, 0);
        window.record(NOW, 0, 1);
        window.record(NOW, 0, 0);
        window.record(NOW.plusMillis(999), 1, 1);
        window.record(NOW.plusSeconds(30), 5, 2);
        assertThat(window.snapshot(NOW.plusSeconds(30))).isEqualTo(new Counts(9, 4));
        assertThat(window.snapshot(NOW)).as("a clock that went back").isEqualTo(new Counts(4, 2));
        assertThat(window.snapshot(NOW.plusSeconds(60))).isEqualTo(new Counts(9, 4));
        assertThat(window.snapshot(NOW.plusSeconds(61))).isEqualTo(new Counts(5, 2));
        assertThat(window.snapshot(NOW.plusSeconds(91))).isEqualTo(Counts.ZERO);
    }

    @Test
    void usesABucketAgainAfterTheWindow() {
        TopicHealthWindow window = new TopicHealthWindow(Duration.ofMinutes(1));
        window.record(NOW, 3, 1);
        window.record(NOW.plusSeconds(60), 1, 2);
        assertThat(window.snapshot(NOW.plusSeconds(60))).isEqualTo(new Counts(1, 2));
    }

    @Test
    void aBucketIsRoundedUpSoThatTheBucketsHoldTheWholeWindow() {
        TopicHealthWindow window = new TopicHealthWindow(Duration.ofMillis(61)); // buckets of 2 ms
        window.record(NOW, 1, 0);
        window.record(NOW.plusMillis(61), 1, 0);
        assertThat(window.snapshot(NOW.plusMillis(61))).isEqualTo(new Counts(2, 0));
        assertThat(window.snapshot(NOW.plusMillis(64))).isEqualTo(new Counts(1, 0));

        TopicHealthWindow tiny = new TopicHealthWindow(Duration.ZERO);
        tiny.record(NOW, 1, 1);
        assertThat(tiny.snapshot(NOW)).isEqualTo(new Counts(1, 1));
        assertThat(tiny.snapshot(NOW.plusMillis(2))).isEqualTo(Counts.ZERO);
    }
}
