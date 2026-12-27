package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code ClusterAdmin.queueSnapshots()}, which the health limits, the metrics and the dashboard's charts go by. */
class QueueSnapshotTest {

    static final TopicRef<String> REMINDERS = TopicRef.of("reminders", String.class);
    static final TopicRef<String> BROKEN = TopicRef.of("broken", String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .topic(REMINDERS, _ -> Decision.success())
            .topic(BROKEN, options -> options.retryPolicy(RetryPolicy.standard().attempts(2)),
                _ -> Decision.retry(new IllegalStateException("down"))));

    @Test
    void aTaskThatWasPushedForLaterHasOnlyWaitedSinceItWasDue() {
        ext.varde().push(TaskDraft.builder(REMINDERS, "tomorrow").payload("x").delay(Duration.ofDays(1)).build());
        assertThat(snapshot(REMINDERS).oldestReadyAt()).isNull();

        ext.tester().advanceClock(Duration.ofDays(1).plusMinutes(5));

        VardeAdmin.TopicQueueSnapshot snapshot = snapshot(REMINDERS);
        assertThat(snapshot.ready()).isEqualTo(1);
        Instant since = snapshot.oldestReadyAt();
        assertThat(since).isNotNull();
        assertThat(Duration.between(since, snapshot.takenAt())).isBetween(Duration.ofMinutes(4), Duration.ofMinutes(10));
    }

    @Test
    void aTaskIsFailingUntilItIsADeadLetter() {
        ext.varde().push(BROKEN, "x", "x");
        ext.tester().step(BROKEN);

        assertThat(snapshot(BROKEN).failing()).isEqualTo(1);
        assertThat(snapshot(BROKEN).oldestFailingAt()).isNotNull();

        ext.tester().drain(BROKEN);

        assertThat(snapshot(BROKEN).deadLetter()).isEqualTo(1);
        assertThat(snapshot(BROKEN).failing()).isZero();
        assertThat(snapshot(BROKEN).oldestFailingAt()).isNull();
    }

    private VardeAdmin.TopicQueueSnapshot snapshot(TopicRef<?> ref) {
        return ext.varde().admin().cluster().queueSnapshots().stream()
            .filter(topic -> topic.topic().equals(ref.name())).findFirst().orElseThrow();
    }
}
