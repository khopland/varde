package io.github.khopland.varde.junit;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeName;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for per-topic {@link DeadLetterAutoRevive} policies. */
class DeadLetterAutoReviveTest {

    @VardeName("ar-capped")
    interface CappedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.retryPolicy(RetryPolicy.none())
                .deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofMinutes(10), 2));
        }
    }

    @VardeName("ar-forever")
    interface ForeverTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.retryPolicy(RetryPolicy.none())
                .deadLetterAutoRevive(DeadLetterAutoRevive.forever(Duration.ofMinutes(5)));
        }
    }

    @VardeName("ar-conflict")
    interface ConflictTopic extends TopicHandler<String> {}

    private final AtomicBoolean cappedSucceeds = new AtomicBoolean(false);
    private final AtomicInteger cappedCalls = new AtomicInteger();
    private final AtomicInteger foreverCalls = new AtomicInteger();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((CappedTopic) _ -> {
            cappedCalls.incrementAndGet();
            return cappedSucceeds.get()
                ? Decision.success()
                : Decision.deadLetter(new IllegalStateException("still broken"));
        })
        .handler((ForeverTopic) _ -> {
            int n = foreverCalls.incrementAndGet();
            return n >= 4
                ? Decision.success()
                : Decision.deadLetter(new IllegalStateException("attempt-" + n));
        })
    );

    @BeforeEach
    void reset() {
        cappedSucceeds.set(false);
        cappedCalls.set(0);
        foreverCalls.set(0);
    }

    @Test
    void revivesAfterDelayUpToMaxRevivesAndManualReviveResetsBudget() {
        long taskId = ext.varde().push(TaskDraft.of(CappedTopic.class, "order-1", "p")).taskId();
        ext.tester().drain(CappedTopic.class);
        assertThat(cappedCalls).hasValue(1);
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isEqualTo(1);

        // Before the 10-minute delay expires, nothing is revived
        ext.tester().advanceClock(Duration.ofMinutes(5));
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isEqualTo(1);
        assertThat(ext.varde().admin().stats(CappedTopic.class).ready()).isZero();

        // Auto-revive #1 after 10+ minutes
        ext.tester().advanceClock(Duration.ofMinutes(6));
        ext.tester().drain(CappedTopic.class);
        assertThat(cappedCalls).hasValue(2);
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isEqualTo(1);

        // Auto-revive #2 after another 10+ minutes
        ext.tester().advanceClock(Duration.ofMinutes(11));
        ext.tester().drain(CappedTopic.class);
        assertThat(cappedCalls).hasValue(3);
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isEqualTo(1);

        // Budget exhausted (maxRevives=2): further clock advances leave it in dead letters
        ext.tester().advanceClock(Duration.ofHours(1));
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isEqualTo(1);
        assertThat(ext.varde().admin().stats(CappedTopic.class).ready()).isZero();

        // Manual revive resets the auto-revive counter
        long deadId = ext.varde().admin().deadLetters(CappedTopic.class, 10).getFirst().taskId();
        assertThat(deadId).isNotEqualTo(taskId);
        assertThat(ext.varde().admin().reviveDeadLetters(deadId)).isEqualTo(1);
        ext.tester().drain(CappedTopic.class);
        assertThat(cappedCalls).hasValue(4);
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isEqualTo(1);

        // Now auto-revive works again and succeeds once downstream recovers
        cappedSucceeds.set(true);
        ext.tester().advanceClock(Duration.ofMinutes(11));
        ext.tester().drain(CappedTopic.class);
        assertThat(cappedCalls).hasValue(5);
        assertThat(ext.varde().admin().stats(CappedTopic.class).deadLetter()).isZero();
        assertThat(ext.varde().admin().recentOutcomes(CappedTopic.class, 10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void foreverPolicyRevivesWithoutCapAndPausedTopicsAreSkipped() {
        ext.varde().push(TaskDraft.of(ForeverTopic.class, "f-1", "p"));
        ext.tester().drain(ForeverTopic.class);
        assertThat(foreverCalls).hasValue(1);

        // Pause the topic: auto-revive must leave its dead letters alone while paused
        ext.varde().admin().pause(ForeverTopic.class);
        ext.tester().advanceClock(Duration.ofMinutes(10));
        assertThat(ext.varde().admin().stats(ForeverTopic.class).deadLetter()).isEqualTo(1);
        assertThat(ext.varde().admin().stats(ForeverTopic.class).ready()).isZero();

        // Resume and advance through 3 auto-revives (4 total attempts) until it succeeds
        ext.varde().admin().resume(ForeverTopic.class);
        for (int i = 0; i < 3; i++) {
            ext.tester().advanceClock(Duration.ofMinutes(6));
            ext.tester().drain(ForeverTopic.class);
        }
        assertThat(foreverCalls).hasValue(4);
        assertThat(ext.varde().admin().stats(ForeverTopic.class).deadLetter()).isZero();
        assertThat(ext.varde().admin().recentOutcomes(ForeverTopic.class, 10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void topicInfoExposesPolicyAndSameVersionConflictRejectsDifferentAutoRevive() throws Exception {
        VardeAdmin.TopicInfo info = ext.varde().admin().topics().stream()
            .filter(t -> t.name().equals("ar-capped"))
            .findFirst()
            .orElseThrow();
        assertThat(info.deadLetterAutoRevive())
            .isEqualTo(DeadLetterAutoRevive.after(Duration.ofMinutes(10), 2));

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool1 = db.newPool(4);
             HikariDataSource pool2 = db.newPool(4)) {
            Varde nodeA = Varde.builder(pool1)
                .nodeName("node-a")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new ConflictTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofMinutes(10), 3))
                            .settingsVersion(1);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();
            Varde nodeB = Varde.builder(pool2)
                .nodeName("node-b")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new ConflictTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofMinutes(30), 3))
                            .settingsVersion(1);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();

            nodeA.start();
            try {
                assertThatThrownBy(nodeB::start)
                    .isInstanceOf(VardeException.class)
                    .hasMessageContaining("dead_letter_auto_revive_ms")
                    .cause()
                    .isInstanceOf(SQLException.class)
                    .extracting(e -> ((SQLException) e).getSQLState())
                    .isEqualTo("P0412");
            } finally {
                nodeA.close();
            }
        }
    }
}
