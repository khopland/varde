package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for head-of-line blocking ({@link LaneBlocking}) on {@link Ordering#SINGULAR} topics.
 */
class LaneBlockingTest {

    static final TopicRef<String> NONE_TOPIC = TopicRef.of("lb-none", String.class);
    interface NoneTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return NONE_TOPIC; }
    }

    static final TopicRef<String> DEAD_ONLY_TOPIC = TopicRef.of("lb-dead", String.class);
    interface DeadOnlyTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DEAD_ONLY_TOPIC; }
    }

    static final TopicRef<String> DEAD_AND_SUSPENDED_TOPIC = TopicRef.of("lb-dead-susp", String.class);
    interface DeadAndSuspendedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DEAD_AND_SUSPENDED_TOPIC; }
    }

    static final TopicRef<String> UPGRADE_TOPIC = TopicRef.of("lb-upgrade", String.class);
    interface UpgradeTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return UPGRADE_TOPIC; }
    }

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
        long dead = varde.push(TaskDraft.of(NONE_TOPIC, "k1", "boom")).taskId();
        long afterDead = varde.push(TaskDraft.of(NONE_TOPIC, "k1", "v2")).taskId();
        long suspended = varde.push(TaskDraft.of(NONE_TOPIC, "k2", "park")).taskId();
        long afterSuspended = varde.push(TaskDraft.of(NONE_TOPIC, "k2", "v2")).taskId();

        ext.tester().drain(NONE_TOPIC);

        assertThat(state(dead)).isEqualTo("dead_letter");
        assertThat(state(afterDead)).isEqualTo("succeeded");
        assertThat(state(suspended)).isEqualTo("suspended");
        assertThat(state(afterSuspended)).isEqualTo("succeeded");
        assertThat(handled).containsExactlyInAnyOrder("none:k1=v2", "none:k2=v2");
    }

    @Test
    void onDeadLetterBlocksKeyUntilRevivedDiscardedOrReplacedWhileAllowingOtherKeysAndSuspended() {
        Varde varde = ext.varde();
        long deadA = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "A", "boom")).taskId();
        long waitingA = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "A", "a2")).taskId();
        long otherB = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "B", "b1")).taskId();
        long suspendedS = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "S", "park")).taskId();
        long afterSuspendedS = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "S", "s2")).taskId();

        ext.tester().drain(DEAD_ONLY_TOPIC);

        assertThat(state(deadA)).isEqualTo("dead_letter");
        assertThat(state(waitingA)).isEqualTo("ready");
        assertThat(state(otherB)).isEqualTo("succeeded");
        assertThat(state(suspendedS)).isEqualTo("suspended");
        assertThat(state(afterSuspendedS)).isEqualTo("succeeded");

        // Unblock A by reviving it: revived task (priority 1) runs BEFORE waitingA.
        failBoom.set(false);
        assertThat(varde.admin().tasks(deadA).revive()).isEqualTo(1);
        ext.tester().drain(DEAD_ONLY_TOPIC);

        assertThat(varde.admin().find(deadA)).isEmpty();
        assertThat(state(waitingA)).isEqualTo("succeeded");
        assertThat(handled).containsSubsequence("dead:A=boom", "dead:A=a2");

        // Unblock C by discarding it.
        failBoom.set(true);
        long deadC = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "C", "boom")).taskId();
        long waitingC = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "C", "c2")).taskId();
        ext.tester().drain(DEAD_ONLY_TOPIC);
        assertThat(state(waitingC)).isEqualTo("ready");

        assertThat(varde.admin().tasks(deadC).discard()).isEqualTo(1);
        ext.tester().drain(DEAD_ONLY_TOPIC);
        assertThat(state(waitingC)).isEqualTo("succeeded");

        // REPLACE_WAITING cancels waitingD but leaves deadD blocking the lane; REPLACE clears both and runs.
        long deadD = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "D", "boom")).taskId();
        long waitingD = varde.push(TaskDraft.of(DEAD_ONLY_TOPIC, "D", "d2")).taskId();
        ext.tester().drain(DEAD_ONLY_TOPIC);
        assertThat(state(waitingD)).isEqualTo("ready");

        long freshD = varde.push(TaskDraft.builder(DEAD_ONLY_TOPIC, "D")
            .payload("d3").insertion(Insertion.REPLACE_WAITING).build()).taskId();
        ext.tester().drain(DEAD_ONLY_TOPIC);
        assertThat(state(waitingD)).isEqualTo("cancelled");
        assertThat(state(deadD)).isEqualTo("dead_letter");
        assertThat(state(freshD)).isEqualTo("ready");

        long replacedD = varde.replace(DEAD_ONLY_TOPIC, "D", "d4").taskId();
        ext.tester().drain(DEAD_ONLY_TOPIC);
        assertThat(state(deadD)).isEqualTo("cancelled");
        assertThat(state(freshD)).isEqualTo("cancelled");
        assertThat(state(replacedD)).isEqualTo("succeeded");
        assertThat(handled).contains("dead:D=d4");
    }

    @Test
    void onDeadLetterAndSuspendedBlocksOnBothAndUnblocksOnResumeCancelOrReplace() {
        Varde varde = ext.varde();
        long suspA = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "A", "park")).taskId();
        long waitingA = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "A", "a2")).taskId();
        long deadD = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "D", "boom")).taskId();
        long waitingD = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "D", "d2")).taskId();
        long otherB = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "B", "b1")).taskId();

        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);

        assertThat(state(suspA)).isEqualTo("suspended");
        assertThat(state(waitingA)).isEqualTo("ready");
        assertThat(state(deadD)).isEqualTo("dead_letter");
        assertThat(state(waitingD)).isEqualTo("ready");
        assertThat(state(otherB)).isEqualTo("succeeded");

        // Unblock A by resuming it: resumed task runs BEFORE waitingA.
        suspendPark.set(false);
        assertThat(varde.admin().tasks(suspA).resume()).isEqualTo(1);
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(suspA)).isEqualTo("succeeded");
        assertThat(state(waitingA)).isEqualTo("succeeded");
        assertThat(handled).containsSubsequence("both:A=park", "both:A=a2");

        // Unblock C via cancelling the suspended task.
        suspendPark.set(true);
        long suspC = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "C", "park")).taskId();
        long waitingC = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "C", "c2")).taskId();
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(waitingC)).isEqualTo("ready");

        assertThat(varde.admin().tasks(suspC).cancel()).isEqualTo(1);
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(suspC)).isEqualTo("cancelled");
        assertThat(state(waitingC)).isEqualTo("succeeded");

        // REPLACE_WAITING keeps suspended blocker in place; REPLACE clears it and unblocks.
        long suspE = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "E", "park")).taskId();
        long waitingE = varde.push(TaskDraft.of(DEAD_AND_SUSPENDED_TOPIC, "E", "e2")).taskId();
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(waitingE)).isEqualTo("ready");

        long freshE = varde.push(TaskDraft.builder(DEAD_AND_SUSPENDED_TOPIC, "E")
            .payload("e3").insertion(Insertion.REPLACE_WAITING).build()).taskId();
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(waitingE)).isEqualTo("cancelled");
        assertThat(state(suspE)).isEqualTo("suspended");
        assertThat(state(freshE)).isEqualTo("ready");

        long replacedE = varde.replace(DEAD_AND_SUSPENDED_TOPIC, "E", "e4").taskId();
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(suspE)).isEqualTo("cancelled");
        assertThat(state(freshE)).isEqualTo("cancelled");
        assertThat(state(replacedE)).isEqualTo("succeeded");

        // Dead letter D is still blocked until discarded.
        assertThat(state(waitingD)).isEqualTo("ready");
        assertThat(varde.admin().tasks(deadD).discard()).isEqualTo(1);
        ext.tester().drain(DEAD_AND_SUSPENDED_TOPIC);
        assertThat(state(waitingD)).isEqualTo("succeeded");
    }

    @Test
    void settingsVersionUpgradeEnablesLaneBlockingAndIsReportedByAdmin() {
        VardeAdmin.TopicInfo before = ext.varde().admin().cluster().topics().stream()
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

            VardeAdmin.TopicInfo after = upgraded.admin().cluster().topics().stream()
                .filter(t -> t.name().equals("lb-upgrade")).findFirst().orElseThrow();
            assertThat(after.laneBlocking()).isEqualTo(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);

            long dead = upgraded.push(TaskDraft.of(UPGRADE_TOPIC, "K", "boom")).taskId();
            long waiting = upgraded.push(TaskDraft.of(UPGRADE_TOPIC, "K", "k2")).taskId();
            long other = upgraded.push(TaskDraft.of(UPGRADE_TOPIC, "M", "m1")).taskId();

            awaitState(upgraded, dead, "dead_letter");
            awaitState(upgraded, other, "succeeded");
            assertThat(upgraded.admin().find(waiting).orElseThrow().state()).isEqualTo("ready");

            // Discarding the dead letter wakes the live engine and unblocks waiting.
            assertThat(upgraded.admin().tasks(dead).discard()).isEqualTo(1);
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
