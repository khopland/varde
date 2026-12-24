package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeName;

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

    @VardeName("parity")
    interface ParityTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("parity-other")
    interface OtherTopic extends TopicHandler<String> {}

    @VardeName(RETIRED)
    interface RetiredTopic extends TopicHandler<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((ParityTopic) task -> "bad".equals(task.payload())
            ? Decision.deadLetter(new IllegalStateException("bad"))
            : Decision.success())
        .handler((OtherTopic) _ -> Decision.success())
    );

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    private PushResult push(String identifier, String payload) {
        return ext.varde().push(TaskDraft.of(ParityTopic.class, identifier, payload));
    }

    private PushResult pushLater(Class<? extends TopicHandler<String>> topic, String identifier) {
        return ext.varde().push(TaskDraft.builder(topic, identifier).payload("x").delay(Duration.ofHours(1)).build());
    }

    @Test
    void replaysAnOutcomeByTaskIdAlone() {
        PushResult done = push("r-1", "ok");
        ext.tester().drain(ParityTopic.class);

        Optional<Long> replayed = admin().replay(done.taskId());

        assertThat(replayed).hasValueSatisfying(id -> assertThat(id).isGreaterThan(done.taskId()));
        assertThat(admin().topic(ParityTopic.class).stats().ready()).isEqualTo(1);
        assertThat(admin().replay(Long.MAX_VALUE)).isEmpty();
    }

    @Test
    void idMutationsTakeTheTopicClassAndIgnoreOtherTopicsIds() {
        PushResult mine = pushLater(ParityTopic.class, "m-1");
        PushResult other = pushLater(OtherTopic.class, "o-1");

        assertThat(admin().topic(ParityTopic.class).tasks(mine.taskId(), other.taskId()).suspend("hold")).isEqualTo(1);
        assertThat(admin().topic(ParityTopic.class).stats().suspended()).isEqualTo(1);
        assertThat(admin().topic(ParityTopic.class).tasks(mine.taskId(), other.taskId()).resume()).isEqualTo(1);
        assertThat(admin().topic(OtherTopic.class).tasks(mine.taskId(), other.taskId()).runNow()).isEqualTo(1);
        assertThat(admin().topic(ParityTopic.class).tasks(mine.taskId(), other.taskId()).cancel()).isEqualTo(1);
        assertThat(admin().topic(OtherTopic.class).stats().ready()).isEqualTo(1);

        PushResult dead1 = push("d-1", "bad");
        PushResult dead2 = push("d-2", "bad");
        PushResult dead3 = push("d-3", "bad");
        ext.tester().drain(ParityTopic.class);
        assertThat(admin().topic(ParityTopic.class).stats().deadLetter()).isEqualTo(3);

        assertThat(admin().topic(OtherTopic.class).tasks(dead1.taskId()).revive()).isZero();
        assertThat(admin().topic(ParityTopic.class).tasks(dead1.taskId()).revive()).isEqualTo(1);
        assertThat(admin().topic(ParityTopic.class).tasks(dead2.taskId()).discard()).isEqualTo(1);
        assertThat(admin().topic(ParityTopic.class).tasks(dead3.taskId()).discard("gone", "ops")).isEqualTo(1);
        assertThat(admin().topic(ParityTopic.class).stats().deadLetter()).isZero();
        assertThat(admin().topic(ParityTopic.class).stats().ready()).isEqualTo(1);
    }

    @Test
    void suspendsBySelectorWithoutAReason() {
        pushLater(ParityTopic.class, "s-1");
        pushLater(ParityTopic.class, "s-2");

        assertThat(admin().tasks(Selector.builder(ParityTopic.class).limit(10).build()).suspend()).isEqualTo(2);
        assertThat(admin().topic(ParityTopic.class).stats().suspended()).isEqualTo(2);
    }

    @Test
    void selectorTakesCompletedBoundsOneAtATime() {
        Instant from = Instant.parse("2026-01-01T00:00:00Z");
        Instant to = from.plus(Duration.ofDays(1));

        Selector split = Selector.builder(ParityTopic.class).completedAfter(from).completedBefore(to).limit(5).build();

        assertThat(split).isEqualTo(Selector.builder(ParityTopic.class).completedBetween(from, to).limit(5).build());
        assertThat(Selector.builder(ParityTopic.class).completedAfter(from).limit(5).build().completedBefore()).isNull();
    }

    @Test
    void selectorRejectsInvertedRanges() {
        Instant early = Instant.parse("2026-01-01T00:00:00Z");
        Instant late = early.plusSeconds(60);

        assertThatThrownBy(() -> Selector.builder(ParityTopic.class).createdAfter(late).createdBefore(early).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("createdAfter");
        assertThatThrownBy(() -> Selector.builder(ParityTopic.class).deadAfter(late).deadBefore(early).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("deadAfter");
        assertThatThrownBy(() -> Selector.builder(ParityTopic.class).completedBetween(late, early).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("completedAfter");
        assertThatThrownBy(() -> Selector.builder(ParityTopic.class).afterTaskId(10).beforeTaskId(10).limit(1).build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("afterTaskId");
        Selector bounded = Selector.builder(ParityTopic.class).beforeTaskId(10).limit(1).build();
        assertThatThrownBy(() -> bounded.withAfterTaskId(11)).isInstanceOf(IllegalArgumentException.class);

        // Equal time bounds are an empty range, and beforeTaskId 0 is unbounded
        assertThatCode(() -> Selector.builder(ParityTopic.class).createdAfter(early).createdBefore(early)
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

    @Test
    void rateLimitPeriodIsBoundedByWhatOverridesCanHold() {
        Duration tooLong = VardeAdmin.RateLimitOverride.MAX_PER.plusMillis(1);

        assertThatThrownBy(() -> admin().topic("parity").setRateLimit(1, tooLong, 1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("at most");
        assertThat(admin().topic("parity").rateLimit()).isEmpty();

        VardeAdmin.RateLimitOverride saved = admin().topic("parity").setRateLimit(1, VardeAdmin.RateLimitOverride.MAX_PER, 1);
        assertThat(admin().topic("parity").rateLimit()).hasValueSatisfying(o -> assertThat(o.per()).isEqualTo(saved.per()));
    }

    @Test
    void deleteTopicRemovesItsRateLimitRows() {
        PushResult done = ext.varde().push(TaskDraft.of(RetiredTopic.class, "x-1", "x"));
        admin().tasks(done.taskId()).cancel();
        admin().topic(RETIRED).setRateLimit(5, Duration.ofSeconds(1), 5);
        admin().topic("parity").setRateLimit(5, Duration.ofSeconds(1), 5);

        assertThat(admin().topic(RetiredTopic.class).delete()).isPresent();

        assertThat(admin().topic(RETIRED).rateLimit()).isEmpty();
        assertThat(admin().topic("parity").rateLimit()).isPresent();
    }
}
