package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for head-of-line blocking ({@link LaneBlocking}) on {@link Ordering#SINGULAR} topics.
 */
class LaneBlockingTest {

    @VardeName("lb-none")
    interface NoneTopic extends TopicHandler<String> {}

    @VardeName("lb-dead")
    interface DeadOnlyTopic extends TopicHandler<String> {}

    @VardeName("lb-dead-susp")
    interface DeadAndSuspendedTopic extends TopicHandler<String> {}

    @VardeName("lb-upgrade")
    interface UpgradeTopic extends TopicHandler<String> {}

    private final AtomicBoolean failBoom = new AtomicBoolean(true);
    private final AtomicBoolean suspendPark = new AtomicBoolean(true);
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler(new NoneTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.NONE)
                    .replaceable(true).retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> task) {
                return handleTask("none", task);
            }
        })
        .handler(new DeadOnlyTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER)
                    .replaceable(true).retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> task) {
                return handleTask("dead", task);
            }
        })
        .handler(new DeadAndSuspendedTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED)
                    .replaceable(true).retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> task) {
                return handleTask("both", task);
            }
        })
        .handler(new UpgradeTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.NONE)
                    .retryPolicy(RetryPolicy.none()).succeededRetentionDays(1).settingsVersion(0);
            }

            @Override
            public Decision handle(Task<String> task) {
                return handleTask("upgrade", task);
            }
        }));

    private Decision handleTask(String prefix, Task<String> task) {
        if ("boom".equals(task.payload()) && failBoom.get()) {
            return Decision.deadLetter(new IllegalStateException("boom:" + task.identifier()));
        }
        if ("park".equals(task.payload()) && suspendPark.get()) {
            return Decision.suspend("park:" + task.identifier());
        }
        handled.add(prefix + ":" + task.identifier() + "=" + task.payload());
        return Decision.success();
    }

    @Test
    void fifoTopicRejectsNonNoneLaneBlocking() {
        assertThatThrownBy(() -> TopicOptions.builder()
            .ordering(Ordering.FIFO)
            .laneBlocking(LaneBlocking.ON_DEAD_LETTER)
            .build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SINGULAR");

        assertThatThrownBy(() -> TopicOptions.builder()
            .ordering(Ordering.FIFO)
            .laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED)
            .build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SINGULAR");

        TopicOptions valid = TopicOptions.builder()
            .ordering(Ordering.FIFO)
            .laneBlocking(LaneBlocking.NONE)
            .build();
        assertThat(valid.laneBlocking()).isEqualTo(LaneBlocking.NONE);
    }

    @Test
    void noneLaneBlockingLetsLaterTasksProceedPastDeadLetterAndSuspended() {
        Varde varde = ext.varde();
        long dead = varde.push(TaskDraft.of(NoneTopic.class, "k1", "boom")).taskId();
        long afterDead = varde.push(TaskDraft.of(NoneTopic.class, "k1", "v2")).taskId();
        long suspended = varde.push(TaskDraft.of(NoneTopic.class, "k2", "park")).taskId();
        long afterSuspended = varde.push(TaskDraft.of(NoneTopic.class, "k2", "v2")).taskId();

        ext.tester().drain(NoneTopic.class);

        assertThat(state(dead)).isEqualTo("dead_letter");
        assertThat(state(afterDead)).isEqualTo("succeeded");
        assertThat(state(suspended)).isEqualTo("suspended");
        assertThat(state(afterSuspended)).isEqualTo("succeeded");
        assertThat(handled).containsExactlyInAnyOrder("none:k1=v2", "none:k2=v2");
    }

    @Test
    void onDeadLetterBlocksKeyUntilRevivedDiscardedOrReplacedWhileAllowingOtherKeysAndSuspended() {
        Varde varde = ext.varde();
        long deadA = varde.push(TaskDraft.of(DeadOnlyTopic.class, "A", "boom")).taskId();
        long waitingA = varde.push(TaskDraft.of(DeadOnlyTopic.class, "A", "a2")).taskId();
        long otherB = varde.push(TaskDraft.of(DeadOnlyTopic.class, "B", "b1")).taskId();
        long suspendedS = varde.push(TaskDraft.of(DeadOnlyTopic.class, "S", "park")).taskId();
        long afterSuspendedS = varde.push(TaskDraft.of(DeadOnlyTopic.class, "S", "s2")).taskId();

        ext.tester().drain(DeadOnlyTopic.class);

        assertThat(state(deadA)).isEqualTo("dead_letter");
        assertThat(state(waitingA)).isEqualTo("ready");
        assertThat(state(otherB)).isEqualTo("succeeded");
        assertThat(state(suspendedS)).isEqualTo("suspended");
        assertThat(state(afterSuspendedS)).isEqualTo("succeeded");

        // Unblock A via reviveDeadLetters: revived task (priority 1) runs BEFORE waitingA.
        failBoom.set(false);
        assertThat(varde.admin().reviveDeadLetters(deadA)).isEqualTo(1);
        ext.tester().drain(DeadOnlyTopic.class);

        assertThat(varde.admin().find(deadA)).isEmpty();
        assertThat(state(waitingA)).isEqualTo("succeeded");
        assertThat(handled).containsSubsequence("dead:A=boom", "dead:A=a2");

        // Unblock C via discardDeadLetters.
        failBoom.set(true);
        long deadC = varde.push(TaskDraft.of(DeadOnlyTopic.class, "C", "boom")).taskId();
        long waitingC = varde.push(TaskDraft.of(DeadOnlyTopic.class, "C", "c2")).taskId();
        ext.tester().drain(DeadOnlyTopic.class);
        assertThat(state(waitingC)).isEqualTo("ready");

        assertThat(varde.admin().discardDeadLetters(deadC)).isEqualTo(1);
        ext.tester().drain(DeadOnlyTopic.class);
        assertThat(state(waitingC)).isEqualTo("succeeded");

        // REPLACE_WAITING cancels waitingD but leaves deadD blocking the lane; REPLACE clears both and runs.
        long deadD = varde.push(TaskDraft.of(DeadOnlyTopic.class, "D", "boom")).taskId();
        long waitingD = varde.push(TaskDraft.of(DeadOnlyTopic.class, "D", "d2")).taskId();
        ext.tester().drain(DeadOnlyTopic.class);
        assertThat(state(waitingD)).isEqualTo("ready");

        long freshD = varde.push(TaskDraft.builder(DeadOnlyTopic.class, "D")
            .payload("d3").insertion(Insertion.REPLACE_WAITING).build()).taskId();
        ext.tester().drain(DeadOnlyTopic.class);
        assertThat(state(waitingD)).isEqualTo("cancelled");
        assertThat(state(deadD)).isEqualTo("dead_letter");
        assertThat(state(freshD)).isEqualTo("ready");

        long replacedD = varde.replace(DeadOnlyTopic.class, "D", "d4").taskId();
        ext.tester().drain(DeadOnlyTopic.class);
        assertThat(state(deadD)).isEqualTo("cancelled");
        assertThat(state(freshD)).isEqualTo("cancelled");
        assertThat(state(replacedD)).isEqualTo("succeeded");
        assertThat(handled).contains("dead:D=d4");
    }

    @Test
    void onDeadLetterAndSuspendedBlocksOnBothAndUnblocksOnResumeCancelOrReplace() {
        Varde varde = ext.varde();
        long suspA = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "A", "park")).taskId();
        long waitingA = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "A", "a2")).taskId();
        long deadD = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "D", "boom")).taskId();
        long waitingD = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "D", "d2")).taskId();
        long otherB = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "B", "b1")).taskId();

        ext.tester().drain(DeadAndSuspendedTopic.class);

        assertThat(state(suspA)).isEqualTo("suspended");
        assertThat(state(waitingA)).isEqualTo("ready");
        assertThat(state(deadD)).isEqualTo("dead_letter");
        assertThat(state(waitingD)).isEqualTo("ready");
        assertThat(state(otherB)).isEqualTo("succeeded");

        // Unblock A via resumeSuspended: resumed task runs BEFORE waitingA.
        suspendPark.set(false);
        assertThat(varde.admin().resumeSuspended(suspA)).isEqualTo(1);
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(suspA)).isEqualTo("succeeded");
        assertThat(state(waitingA)).isEqualTo("succeeded");
        assertThat(handled).containsSubsequence("both:A=park", "both:A=a2");

        // Unblock C via cancelling the suspended task.
        suspendPark.set(true);
        long suspC = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "C", "park")).taskId();
        long waitingC = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "C", "c2")).taskId();
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(waitingC)).isEqualTo("ready");

        assertThat(varde.admin().cancel(suspC)).isEqualTo(1);
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(suspC)).isEqualTo("cancelled");
        assertThat(state(waitingC)).isEqualTo("succeeded");

        // REPLACE_WAITING keeps suspended blocker in place; REPLACE clears it and unblocks.
        long suspE = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "E", "park")).taskId();
        long waitingE = varde.push(TaskDraft.of(DeadAndSuspendedTopic.class, "E", "e2")).taskId();
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(waitingE)).isEqualTo("ready");

        long freshE = varde.push(TaskDraft.builder(DeadAndSuspendedTopic.class, "E")
            .payload("e3").insertion(Insertion.REPLACE_WAITING).build()).taskId();
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(waitingE)).isEqualTo("cancelled");
        assertThat(state(suspE)).isEqualTo("suspended");
        assertThat(state(freshE)).isEqualTo("ready");

        long replacedE = varde.replace(DeadAndSuspendedTopic.class, "E", "e4").taskId();
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(suspE)).isEqualTo("cancelled");
        assertThat(state(freshE)).isEqualTo("cancelled");
        assertThat(state(replacedE)).isEqualTo("succeeded");

        // Dead letter D is still blocked until discarded.
        assertThat(state(waitingD)).isEqualTo("ready");
        assertThat(varde.admin().discardDeadLetters(deadD)).isEqualTo(1);
        ext.tester().drain(DeadAndSuspendedTopic.class);
        assertThat(state(waitingD)).isEqualTo("succeeded");
    }

    @Test
    void settingsVersionUpgradeEnablesLaneBlockingAndIsReportedByAdmin() {
        VardeAdmin.TopicInfo before = ext.varde().admin().topics().stream()
            .filter(t -> t.name().equals("lb-upgrade")).findFirst().orElseThrow();
        assertThat(before.laneBlocking()).isEqualTo(LaneBlocking.NONE);

        try (Varde upgraded = Varde.builder(ext.dataSource())
            .nodeName("lb-upgrade-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .handler(new UpgradeTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.ordering(Ordering.SINGULAR)
                        .laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED)
                        .retryPolicy(RetryPolicy.none())
                        .succeededRetentionDays(1)
                        .pollInterval(Duration.ofMillis(20))
                        .settingsVersion(1);
                }

                @Override
                public Decision handle(Task<String> task) {
                    return handleTask("upgrade", task);
                }
            })
            .build()) {
            upgraded.start();

            VardeAdmin.TopicInfo after = upgraded.admin().topics().stream()
                .filter(t -> t.name().equals("lb-upgrade")).findFirst().orElseThrow();
            assertThat(after.laneBlocking()).isEqualTo(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);

            long dead = upgraded.push(TaskDraft.of(UpgradeTopic.class, "K", "boom")).taskId();
            long waiting = upgraded.push(TaskDraft.of(UpgradeTopic.class, "K", "k2")).taskId();
            long other = upgraded.push(TaskDraft.of(UpgradeTopic.class, "M", "m1")).taskId();

            awaitState(upgraded, dead, "dead_letter");
            awaitState(upgraded, other, "succeeded");
            assertThat(upgraded.admin().find(waiting).orElseThrow().state()).isEqualTo("ready");

            // Discarding the dead letter wakes the live engine and unblocks waiting.
            assertThat(upgraded.admin().discardDeadLetters(dead)).isEqualTo(1);
            awaitState(upgraded, waiting, "succeeded");
        }
    }

    private String state(long taskId) {
        return ext.varde().admin().find(taskId).orElseThrow().state();
    }

    private static void awaitState(Varde varde, long taskId, String expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            String cur = varde.admin().find(taskId).map(VardeAdmin.TaskSummary::state).orElse("");
            if (expected.equals(cur)) {
                return;
            }
            Thread.onSpinWait();
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        assertThat(varde.admin().find(taskId).map(VardeAdmin.TaskSummary::state).orElse("<missing>"))
            .as("task %d state", taskId)
            .isEqualTo(expected);
    }
}
