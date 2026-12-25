package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeadLetterGuardTest {

    @VardeName("dlg-guarded")
    interface GuardedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("dlg-other")
    interface OtherTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.retryPolicy(RetryPolicy.none());
        }
    }

    private final List<String> trips = new CopyOnWriteArrayList<>();

    private final DeadLetterGuard guard = DeadLetterGuard.builder()
        .name("payments-guard")
        .topics(GuardedTopic.class)
        .threshold(3)
        .window(Duration.ofMinutes(1))
        .countWhen(e -> !(e instanceof IllegalArgumentException))
        .onTrip((topic, deadLetters, window, reason) -> {
            trips.add(topic + ":" + deadLetters);
            throw new IllegalStateException("a listener that fails must not make it count again");
        })
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .extension(guard)
        .handler((GuardedTopic) task -> Decision.deadLetter(task.identifier().startsWith("bad-input")
            ? new IllegalArgumentException("bad input") : new IllegalStateException("downstream is down")))
        .handler((OtherTopic) _ -> Decision.deadLetter(new IllegalStateException("downstream is down"))));

    @Test
    void pausesATopicWhenEnoughDeadLettersComeWithinTheWindow() {
        push(GuardedTopic.class, "a-1", "a-2");
        ext.tester().drain(GuardedTopic.class);
        assertThat(guard.count(GuardedTopic.class)).isEqualTo(2);
        assertThat(topic("dlg-guarded").paused()).isFalse();

        // Dead letters older than the window no longer count
        ext.advanceClock(Duration.ofMinutes(2));
        assertThat(guard.count(GuardedTopic.class)).isZero();
        push(GuardedTopic.class, "b-1", "b-2", "bad-input-1");
        ext.tester().drain(GuardedTopic.class);
        assertThat(topic("dlg-guarded").paused()).isFalse(); // the bad input is the task's own fault and does not count

        push(GuardedTopic.class, "b-3");
        ext.tester().drain(GuardedTopic.class);

        VardeAdmin.TopicInfo info = topic("dlg-guarded");
        assertThat(info.paused()).isTrue();
        assertThat(info.pausedBy()).isEqualTo("payments-guard");
        assertThat(info.pausedReason()).contains("3 dead letters within PT1M").contains("downstream is down");
        assertThat(trips).containsExactly("dlg-guarded:3");
        assertThat(guard.tripCount()).isEqualTo(1);
        assertThat(guard.count(GuardedTopic.class)).isZero(); // starts over after the pause
        assertThat(ext.varde().admin().history().ofTopic("dlg-guarded", null, 10)).anySatisfy(action -> {
            assertThat(action.kind()).isEqualTo(AdminAction.Kind.PAUSE_TOPIC);
            assertThat(action.who()).isEqualTo("payments-guard");
        });
        assertThat(guard.diagnostics()).containsKey("dlg-guarded");
    }

    @Test
    void leavesTopicsItDoesNotGuardAlone() {
        push(OtherTopic.class, "o-1", "o-2", "o-3", "o-4");
        ext.tester().drain(OtherTopic.class);

        assertThat(topic("dlg-other").paused()).isFalse();
        assertThat(guard.count("dlg-other")).isZero();
        assertThat(trips).isEmpty();
    }

    @Test
    void validatesItsSettings() {
        assertThatThrownBy(() -> DeadLetterGuard.builder().threshold(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DeadLetterGuard.builder().window(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DeadLetterGuard.builder().name(" ")).isInstanceOf(IllegalArgumentException.class);
    }

    private void push(Class<? extends TopicHandler<String>> topic, String... identifiers) {
        for (String identifier : identifiers) {
            ext.varde().push(TaskDraft.of(topic, identifier, "x"));
        }
    }

    private VardeAdmin.TopicInfo topic(String name) {
        return ext.varde().admin().cluster().topics().stream().filter(t -> t.name().equals(name)).findFirst().orElseThrow();
    }
}
