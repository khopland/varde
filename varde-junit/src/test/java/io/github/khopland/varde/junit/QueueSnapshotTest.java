package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code ClusterAdmin.queueSnapshots()}, which the health limits, the metrics and the dashboard's charts go by. */
class QueueSnapshotTest {

    static final TopicRef<String> REMINDERS = TopicRef.of("reminders", String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.topic(REMINDERS, _ -> Decision.success()));

    @Test
    void aTaskThatWasPushedForLaterHasOnlyWaitedSinceItWasDue() {
        ext.varde().push(TaskDraft.builder(REMINDERS, "tomorrow").payload("x").delay(Duration.ofDays(1)).build());
        assertThat(snapshot().oldestReadyAt()).isNull();

        ext.tester().advanceClock(Duration.ofDays(1).plusMinutes(5));

        VardeAdmin.TopicQueueSnapshot snapshot = snapshot();
        assertThat(snapshot.ready()).isEqualTo(1);
        Instant since = snapshot.oldestReadyAt();
        assertThat(since).isNotNull();
        assertThat(Duration.between(since, snapshot.takenAt())).isBetween(Duration.ofMinutes(4), Duration.ofMinutes(10));
    }

    private VardeAdmin.TopicQueueSnapshot snapshot() {
        return ext.varde().admin().cluster().queueSnapshots().stream()
            .filter(topic -> topic.topic().equals(REMINDERS.name())).findFirst().orElseThrow();
    }
}
