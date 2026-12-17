package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.CompletedTask;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.OutcomeCounts;
import io.github.khopland.varde.VardeAdmin.OutcomeCursor;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link VardeAdmin#outcomes} and {@link VardeAdmin#outcomeCounts}: time-windowed, keyset-paged outcome history. */
class OutcomeHistoryTest {

    private static final Instant BEGIN = Instant.EPOCH;
    private static final Instant END = Instant.parse("9999-01-01T00:00:00Z");

    @VardeName("history-worked")
    interface WorkedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("history-idle")
    interface IdleTopic extends TopicSpec<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .handler((WorkedTopic) task -> task.payload().startsWith("skip")
            ? Decision.filtered("skipped " + task.identifier())
            : Decision.success())
    );

    @Test
    void pagesThroughEveryOutcomeNewestFirstIncludingTiesOnCompletedAt() {
        VardeAdmin admin = ext.varde().admin();
        long[] ids = new long[7];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = ext.varde().push(TaskDraft.of(IdleTopic.class, "p-" + i, "x")).taskId();
        }
        // One cancel call: every outcome shares the same completed_at, so only task_id breaks ties
        assertThat(admin.cancel(ids)).isEqualTo(7);

        List<CompletedTask> seen = new ArrayList<>();
        OutcomeCursor cursor = null;
        for (int pages = 0; pages < 10; pages++) {
            List<CompletedTask> page = admin.outcomes(IdleTopic.class, BEGIN, END, null, cursor, 3);
            if (page.isEmpty()) {
                break;
            }
            assertThat(page).hasSizeLessThanOrEqualTo(3);
            seen.addAll(page);
            cursor = OutcomeCursor.of(page.getLast());
        }

        assertThat(seen).extracting(CompletedTask::taskId)
            .doesNotHaveDuplicates()
            .containsExactlyInAnyOrder(boxed(ids));
        assertThat(seen).isSortedAccordingTo(
            Comparator.comparing(CompletedTask::completedAt).thenComparing(CompletedTask::taskId).reversed());
        assertThat(seen).allSatisfy(o -> assertThat(o.outcome()).isEqualTo(Outcome.CANCELLED));
    }

    @Test
    void filtersByWindowAndOutcomeAndCounts() throws InterruptedException {
        VardeAdmin admin = ext.varde().admin();
        ext.varde().push(TaskDraft.of(WorkedTopic.class, "ok-1", "ok"));
        ext.varde().push(TaskDraft.of(WorkedTopic.class, "skip-1", "skip"));
        awaitTrue(() -> admin.recentOutcomes(WorkedTopic.class, 10).size() == 2);
        PushResult cancelled = ext.varde().push(
            TaskDraft.builder(WorkedTopic.class, "later-1").payload("ok").delay(Duration.ofHours(1)).build());
        assertThat(admin.cancel(cancelled.taskId())).isEqualTo(1);

        List<CompletedTask> all = admin.outcomes(WorkedTopic.class, BEGIN, END, null, null, 10);
        assertThat(all).hasSize(3);
        assertThat(admin.outcomes(WorkedTopic.class, BEGIN, END, Outcome.FILTERED, null, 10))
            .singleElement()
            .satisfies(o -> {
                assertThat(o.identifier()).isEqualTo("skip-1");
                assertThat(o.lastError()).isEqualTo("skipped skip-1");
            });

        // [from, to) is half-open: the newest row is excluded when it is exactly `to`
        CompletedTask newest = all.getFirst();
        Instant oldest = all.getLast().completedAt();
        assertThat(admin.outcomes(WorkedTopic.class, oldest, newest.completedAt(), null, null, 10))
            .extracting(CompletedTask::taskId)
            .doesNotContain(newest.taskId());
        assertThat(admin.outcomes(WorkedTopic.class, newest.completedAt(), END, null, null, 10))
            .extracting(CompletedTask::taskId)
            .contains(newest.taskId());
        assertThat(admin.outcomes(WorkedTopic.class, END.minusSeconds(60), END, null, null, 10)).isEmpty();

        OutcomeCounts counts = admin.outcomeCounts(WorkedTopic.class, BEGIN, END);
        assertThat(counts.topic()).isEqualTo("history-worked");
        assertThat(counts.total()).isEqualTo(3);
        assertThat(counts.count(Outcome.SUCCEEDED)).isEqualTo(1);
        assertThat(counts.count(Outcome.FILTERED)).isEqualTo(1);
        assertThat(counts.count(Outcome.CANCELLED)).isEqualTo(1);
        assertThat(counts.count(Outcome.EXPIRED)).isZero();
        assertThat(counts.counts()).containsOnlyKeys(Outcome.values());
        assertThat(admin.outcomeCounts(WorkedTopic.class, END.minusSeconds(60), END).total()).isZero();
    }

    @Test
    void countsEveryTopicAndHandlesUnknownTopicsAndBadArguments() {
        VardeAdmin admin = ext.varde().admin();
        long a = ext.varde().push(TaskDraft.of(IdleTopic.class, "c-1", "x")).taskId();
        long b = ext.varde().push(TaskDraft.of(IdleTopic.class, "c-2", "x")).taskId();
        admin.cancel(a, b);

        assertThat(admin.outcomeCounts(BEGIN, END))
            .filteredOn(c -> c.topic().equals("history-idle"))
            .singleElement()
            .satisfies(c -> assertThat(c.count(Outcome.CANCELLED)).isEqualTo(2));
        assertThat(admin.outcomeCounts(BEGIN, END)).extracting(OutcomeCounts::topic).isSorted();

        assertThat(admin.outcomes("history-missing", BEGIN, END, null, null, 10)).isEmpty();
        assertThat(admin.outcomeCounts("history-missing", BEGIN, END).total()).isZero();
        assertThatThrownBy(() -> admin.outcomes(IdleTopic.class, END, BEGIN, null, null, 10))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> admin.outcomes(IdleTopic.class, BEGIN, END, null, null, 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private static Long[] boxed(long[] ids) {
        Long[] out = new Long[ids.length];
        for (int i = 0; i < ids.length; i++) {
            out[i] = ids[i];
        }
        return out;
    }

    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && !condition.getAsBoolean()) {
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
