package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link VardeAdmin} overloads and validation: replay by task id, topic-class overloads of the id mutations,
 * selector ranges, argument checks, rate-limit bounds, and the rate-limit rows that deleting a topic removes.
 */
class AdminApiParityTest {

    private static final String RETIRED = "parity-retired";

    static final TopicRef<String> PARITY_TOPIC = TopicRef.of("parity", String.class);
    interface ParityTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PARITY_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> OTHER_TOPIC = TopicRef.of("parity-other", String.class);

    static final TopicRef<String> RETIRED_TOPIC = TopicRef.of(RETIRED, String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((ParityTopic) task -> "bad".equals(task.payload())
            ? Decision.deadLetter(new IllegalStateException("bad"))
            : Decision.success())
        .topic(OTHER_TOPIC, _ -> Decision.success())
    );

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    private PushResult push(String identifier, String payload) {
        return ext.varde().push(TaskDraft.of(PARITY_TOPIC, identifier, payload));
    }

    private PushResult pushLater(TopicRef<String> topic, String identifier) {
        return ext.varde().push(TaskDraft.builder(topic, identifier).payload("x").delay(Duration.ofHours(1)).build());
    }

    @Test
    void replaysAnOutcomeByTaskIdAlone() {
        PushResult done = push("r-1", "ok");
        ext.tester().drain(PARITY_TOPIC);

        Optional<Long> replayed = admin().replay(done.taskId());

        assertThat(replayed).hasValueSatisfying(id -> assertThat(id).isGreaterThan(done.taskId()));
        assertThat(admin().topic(PARITY_TOPIC).stats().ready()).isEqualTo(1);
        assertThat(admin().replay(Long.MAX_VALUE)).isEmpty();
    }

    @Test
    void idMutationsTakeTheTopicClassAndIgnoreOtherTopicsIds() {
        PushResult mine = pushLater(PARITY_TOPIC, "m-1");
        PushResult other = pushLater(OTHER_TOPIC, "o-1");

        assertThat(admin().topic(PARITY_TOPIC).tasks(mine.taskId(), other.taskId()).suspend("hold")).isEqualTo(1);
        assertThat(admin().topic(PARITY_TOPIC).stats().suspended()).isEqualTo(1);
        assertThat(admin().topic(PARITY_TOPIC).tasks(mine.taskId(), other.taskId()).resume()).isEqualTo(1);
        assertThat(admin().topic(OTHER_TOPIC).tasks(mine.taskId(), other.taskId()).runNow()).isEqualTo(1);
        assertThat(admin().topic(PARITY_TOPIC).tasks(mine.taskId(), other.taskId()).cancel()).isEqualTo(1);
        assertThat(admin().topic(OTHER_TOPIC).stats().ready()).isEqualTo(1);

        PushResult dead1 = push("d-1", "bad");
        PushResult dead2 = push("d-2", "bad");
        PushResult dead3 = push("d-3", "bad");
        ext.tester().drain(PARITY_TOPIC);
        assertThat(admin().topic(PARITY_TOPIC).stats().deadLetter()).isEqualTo(3);

        assertThat(admin().topic(OTHER_TOPIC).tasks(dead1.taskId()).revive()).isZero();
        assertThat(admin().topic(PARITY_TOPIC).tasks(dead1.taskId()).revive()).isEqualTo(1);
        assertThat(admin().topic(PARITY_TOPIC).tasks(dead2.taskId()).discard()).isEqualTo(1);
        assertThat(admin().topic(PARITY_TOPIC).tasks(dead3.taskId()).discard("gone", "ops")).isEqualTo(1);
        assertThat(admin().topic(PARITY_TOPIC).stats().deadLetter()).isZero();
        assertThat(admin().topic(PARITY_TOPIC).stats().ready()).isEqualTo(1);
    }

    @Test
    void suspendsBySelectorWithoutAReason() {
        pushLater(PARITY_TOPIC, "s-1");
        pushLater(PARITY_TOPIC, "s-2");

        assertThat(admin().tasks(TaskSelector.builder(PARITY_TOPIC).limit(10).build()).suspend()).isEqualTo(2);
        assertThat(admin().topic(PARITY_TOPIC).stats().suspended()).isEqualTo(2);
    }

    @Test
    void selectorTakesCompletedBoundsOneAtATime() {
        Instant from = Instant.parse("2026-01-01T00:00:00Z");
        Instant to = from.plus(Duration.ofDays(1));

        TaskSelector split = TaskSelector.builder(PARITY_TOPIC).completedAfter(from).completedBefore(to).limit(5).build();

        assertThat(split).isEqualTo(TaskSelector.builder(PARITY_TOPIC).completedBetween(from, to).limit(5).build());
        assertThat(TaskSelector.builder(PARITY_TOPIC).completedAfter(from).limit(5).build().completedBefore()).isNull();
    }

    @Test
    void selectorRejectsInvertedRanges() {
        Instant early = Instant.parse("2026-01-01T00:00:00Z");
        Instant late = early.plusSeconds(60);

        assertThatThrownBy(() -> TaskSelector.builder(PARITY_TOPIC).createdAfter(late).createdBefore(early).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("createdAfter");
        assertThatThrownBy(() -> TaskSelector.builder(PARITY_TOPIC).deadAfter(late).deadBefore(early).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("deadAfter");
        assertThatThrownBy(() -> TaskSelector.builder(PARITY_TOPIC).completedBetween(late, early).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("completedAfter");
        assertThatThrownBy(() -> TaskSelector.builder(PARITY_TOPIC).afterTaskId(10).beforeTaskId(10).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("afterTaskId");
        TaskSelector bounded = TaskSelector.builder(PARITY_TOPIC).beforeTaskId(10).limit(1).build();
        assertThatThrownBy(() -> bounded.withAfterTaskId(11)).isInstanceOf(IllegalArgumentException.class);

        // Equal time bounds are an empty range, and beforeTaskId 0 is unbounded
        assertThatCode(() -> TaskSelector.builder(PARITY_TOPIC).createdAfter(early).createdBefore(early)
            .afterTaskId(99).limit(1).build()).doesNotThrowAnyException();
    }

    @Test
    @SuppressWarnings("NullAway")
    void readsAndIdMutationsCheckTheirArguments() {
        assertThatThrownBy(() -> admin().topic((String) null).stats()).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> admin().topic((String) null).deadLetters(5)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> admin().topic("parity").deadLetters(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> admin().topic((String) null).recentOutcomes(5)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> admin().topic("parity").recentOutcomes(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> admin().tasks((long[]) null).cancel()).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> admin().tasks((long[]) null).runNow()).isInstanceOf(NullPointerException.class);
    }
}
