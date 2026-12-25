package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import org.junit.jupiter.api.Test;

class BatchDeadlineTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private long nanos = Long.MAX_VALUE - 5_000_000_000L; // nanoTime may pass the largest number
    private final BatchDeadline deadline = new BatchDeadline(Duration.ofSeconds(10), null, InstantSource.fixed(NOW), () -> nanos);

    @Test
    void passesOnceItIsDue() {
        assertThat(deadline.remainingNanos()).isEqualTo(10_000_000_000L);
        assertThat(deadline.instant()).isEqualTo(NOW.plusSeconds(10));
        nanos += 9_999_999_999L;
        assertThat(deadline.pass()).isFalse();
        assertThat(deadline.isPassed()).isFalse();
        nanos++;
        assertThat(deadline.pass()).isTrue();
        assertThat(deadline.isPassed()).isTrue();
        assertThat(deadline.remainingNanos()).isZero();
        assertThat(deadline.exceededMessage()).isEqualTo("Batch deadline of PT10S exceeded");
    }

    @Test
    void onlyMovesToLater() {
        assertThat(deadline.extend(Duration.ofSeconds(10))).isEqualTo(NOW.plusSeconds(10));
        assertThat(deadline.extend(Duration.ofSeconds(3))).isEqualTo(NOW.plusSeconds(10));
        assertThat(deadline.extended()).isFalse();
        nanos += 4_000_000_000L;
        assertThat(deadline.extend(Duration.ofSeconds(20))).isEqualTo(NOW.plusSeconds(20));
        assertThat(deadline.extended()).isTrue();
        assertThat(deadline.remainingNanos()).isEqualTo(20_000_000_000L);
        assertThat(deadline.exceededMessage()).isEqualTo("Batch deadline of PT10S (extended to 2026-01-01T00:00:20Z) exceeded");
    }

    @Test
    void anExecutionTimeoutThatIsShorterComesFirst() {
        BatchDeadline capped = new BatchDeadline(Duration.ofSeconds(10), Duration.ofSeconds(3), InstantSource.fixed(NOW), () -> nanos);
        assertThat(capped.remainingNanos()).isEqualTo(3_000_000_000L);
        assertThat(capped.isTimeout()).isTrue();
        assertThat(capped.extend(Duration.ofSeconds(4))).isEqualTo(NOW.plusSeconds(3));
        assertThat(capped.extended()).isFalse();
    }

    @Test
    void anExecutionTimeoutThatIsLongerCapsExtensions() {
        BatchDeadline capped = new BatchDeadline(Duration.ofSeconds(10), Duration.ofSeconds(20), InstantSource.fixed(NOW), () -> nanos);
        assertThat(capped.remainingNanos()).isEqualTo(10_000_000_000L);
        assertThat(capped.isTimeout()).isFalse();
        assertThat(capped.extend(Duration.ofSeconds(15))).isEqualTo(NOW.plusSeconds(15));
        assertThat(capped.isTimeout()).isFalse();
        assertThat(capped.extend(Duration.ofSeconds(30))).isEqualTo(NOW.plusSeconds(20));
        assertThat(capped.isTimeout()).isTrue();
    }

    @Test
    void staysPassed() {
        nanos += 10_000_000_000L;
        assertThat(deadline.pass()).isTrue();
        assertThat(deadline.extend(Duration.ofSeconds(5))).isEqualTo(NOW);
        assertThat(deadline.extended()).isFalse();
        assertThat(deadline.remainingNanos()).isZero();
    }

    @Test
    void refusesAnExtensionThatMakesNoSense() {
        assertThatThrownBy(() -> deadline.extend(Duration.ofNanos(-1))).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("between 0 and 365 days");
        assertThatThrownBy(() -> deadline.extend(BatchDeadline.MAX_EXTENSION.plusNanos(1))).isInstanceOf(IllegalArgumentException.class);
        assertThat(deadline.extend(Duration.ZERO)).isEqualTo(NOW.plusSeconds(10));
        assertThat(deadline.extend(BatchDeadline.MAX_EXTENSION)).isEqualTo(NOW.plus(BatchDeadline.MAX_EXTENSION));
    }
}
