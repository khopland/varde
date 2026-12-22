package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Selector-based bulk {@link VardeAdmin} mutations: limits, filters, topic isolation, wake-ups and row parity. */
class AdminBulkSelectorTest {

    @VardeName("bulk-dl")
    interface DlTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    @VardeName("bulk-dl-other")
    interface DlOtherTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    @VardeName("bulk-q")
    interface QTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    @VardeName("bulk-q-twin")
    interface QTwinTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    @VardeName("bulk-sing")
    interface SingTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.ordering(Ordering.SINGULAR)
                .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    private final AtomicBoolean healthy = new AtomicBoolean(false);
    private final List<String> dlHandled = new CopyOnWriteArrayList<>();
    private final List<String> qHandled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .handler((DlTopic) task -> {
            if (!healthy.get()) {
                // The payload names the error, so tests can filter dead letters by error text
                return Decision.deadLetter(new IllegalStateException("downstream " + task.payload()));
            }
            dlHandled.add(task.payload());
            return Decision.success();
        })
        .handler((DlOtherTopic) task -> Decision.deadLetter(new IllegalStateException("downstream " + task.payload())))
        .handler((QTopic) task -> {
            qHandled.add(task.payload());
            return Decision.success();
        })
        .handler((QTwinTopic) _ -> Decision.success())
        .handler((SingTopic) _ -> Decision.success())
    );

    private static void fifo(TopicOptions.Builder o) {
        o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none());
    }

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    @Test
    void bulkReviveHonoursLimitIdentifierErrorFilterAndTopicIsolationThenWakesWorkers() {
        for (int i = 0; i < 5; i++) {
            ext.varde().push(TaskDraft.of(DlTopic.class, "acct-a", "timeout-" + i));
        }
        for (int i = 0; i < 2; i++) {
            ext.varde().push(TaskDraft.of(DlTopic.class, "acct-a", "refused-" + i));
            ext.varde().push(TaskDraft.of(DlTopic.class, "acct-b", "timeout-b" + i));
            ext.varde().push(TaskDraft.of(DlOtherTopic.class, "acct-a", "timeout-o" + i));
        }
        ext.awaitIdle(DlTopic.class, Duration.ofSeconds(5));
        ext.awaitIdle(DlOtherTopic.class, Duration.ofSeconds(5));
        assertThat(admin().stats(DlTopic.class).deadLetter()).isEqualTo(9);
        healthy.set(true);

        Selector sel = Selector.builder(DlTopic.class).identifier("acct-a").errorContains("timeout").limit(2).build();
        List<Integer> batches = new ArrayList<>();
        int n;
        while ((n = admin().reviveDeadLetters(sel)) > 0) {
            batches.add(n);
        }
        assertThat(batches).containsExactly(2, 2, 1);

        ext.awaitIdle(DlTopic.class, Duration.ofSeconds(5));
        assertThat(dlHandled).containsExactlyInAnyOrder("timeout-0", "timeout-1", "timeout-2", "timeout-3", "timeout-4");
        // Other identifiers, other error texts, and other topics were left alone
        assertThat(admin().deadLetters(DlTopic.class, 0, 100)).extracting(VardeAdmin.DeadLetterTask::identifier)
            .containsExactlyInAnyOrder("acct-a", "acct-a", "acct-b", "acct-b");
        assertThat(admin().stats(DlOtherTopic.class).deadLetter()).isEqualTo(2);
    }

    @Test
    void bulkDiscardHonoursDeadTimeBoundsAndDeadLettersPageByTaskId() {
        for (int i = 0; i < 4; i++) {
            ext.varde().push(TaskDraft.of(DlTopic.class, "early", "early-" + i));
        }
        ext.awaitIdle(DlTopic.class, Duration.ofSeconds(5));
        Instant boundary = admin().deadLetters(DlTopic.class, 10).getFirst().deadAt().plus(Duration.ofMinutes(1));
        ext.advanceClock(Duration.ofHours(1));
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(DlTopic.class, "late", "late-" + i));
        }
        ext.awaitIdle(DlTopic.class, Duration.ofSeconds(5));

        // Keyset pages in ascending task-id order
        List<Long> paged = new ArrayList<>();
        long after = 0;
        List<VardeAdmin.DeadLetterTask> page;
        while (!(page = admin().deadLetters(DlTopic.class, after, 3)).isEmpty()) {
            assertThat(page.size()).isLessThanOrEqualTo(3);
            page.forEach(d -> paged.add(d.taskId()));
            after = page.getLast().taskId();
        }
        assertThat(paged).hasSize(7).isSorted();

        Selector early = Selector.builder("bulk-dl").deadBefore(boundary).limit(Selector.MAX_LIMIT).build();
        assertThat(admin().discardDeadLetters(early)).isEqualTo(4);
        assertThat(admin().discardDeadLetters(early)).isZero();
        assertThat(admin().deadLetters(DlTopic.class, 0, 100)).extracting(VardeAdmin.DeadLetterTask::identifier)
            .containsOnly("late");
        assertThat(admin().recentOutcomes(DlTopic.class, 10)).extracting(VardeAdmin.CompletedTask::outcome)
            .containsOnly(VardeAdmin.Outcome.DISCARDED).hasSize(4);
    }

    @Test
    void bulkCancelAndRunNowHonourStateCreatedTimeAndTopicIsolation() {
        admin().pause(QTopic.class);
        admin().pause(QTwinTopic.class);
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(QTopic.class, "x", "ready-" + i));
            ext.varde().push(TaskDraft.builder(QTopic.class, "x").payload("later-" + i).delay(Duration.ofHours(2)).build());
            ext.varde().push(TaskDraft.of(QTwinTopic.class, "x", "twin-" + i));
        }
        Instant boundary = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(1));
        ext.advanceClock(Duration.ofHours(1));
        PushResult newer = ext.varde().push(TaskDraft.builder(QTopic.class, "x").payload("newer").delay(Duration.ofHours(2)).build());

        // runNow only touches scheduled tasks created before the boundary
        Selector oldScheduled = Selector.builder(QTopic.class).createdBefore(boundary).limit(2).build();
        assertThat(admin().runNow(oldScheduled)).isEqualTo(2);
        assertThat(admin().runNow(oldScheduled)).isEqualTo(1);
        assertThat(admin().runNow(oldScheduled)).isZero();
        assertThat(admin().stats(QTopic.class).scheduled()).isEqualTo(1);
        assertThat(admin().find(newer.taskId()).orElseThrow().state()).isEqualTo("scheduled");

        Selector ready = Selector.builder(QTopic.class).state(QueueState.READY).limit(4).build();
        assertThat(admin().cancel(ready)).isEqualTo(4);
        assertThat(admin().cancel(ready)).isEqualTo(2);
        assertThat(admin().cancel(ready)).isZero();
        assertThat(admin().stats(QTopic.class)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 1, 0, 0));
        assertThat(admin().stats(QTwinTopic.class).ready()).isEqualTo(3);
        assertThat(admin().recentOutcomes(QTopic.class, 10)).extracting(VardeAdmin.CompletedTask::outcome)
            .containsOnly(VardeAdmin.Outcome.CANCELLED).hasSize(6);
    }

    @Test
    void rescheduleMovesRunTimeAndTaskIsClaimedOnlyAfterIt() {
        admin().pause(QTopic.class);
        ext.varde().push(TaskDraft.of(QTopic.class, "r", "one"));
        PushResult two = ext.varde().push(TaskDraft.of(QTopic.class, "r", "two"));
        // Postgres keeps microseconds (rounding the rest), so compare at the precision it stores
        Instant runAt = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(30)).truncatedTo(ChronoUnit.MICROS);

        Selector sel = Selector.builder(QTopic.class).identifier("r").limit(10).build();
        assertThat(admin().reschedule(sel, runAt)).isEqualTo(2);
        assertThat(admin().reschedule(sel, runAt)).isZero(); // already there: a bulk loop terminates
        assertThat(admin().queuedTasks(QTopic.class, QueueState.SCHEDULED, 0, 10))
            .extracting(VardeAdmin.QueuedTask::runAt).containsOnly(runAt);

        admin().resume(QTopic.class);
        sleep(200);
        assertThat(qHandled).isEmpty();

        ext.advanceClock(Duration.ofMinutes(31));
        ext.awaitIdle(QTopic.class, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("one", "two");

        // Finished tasks are never touched
        assertThat(admin().reschedule(Instant.EPOCH, two.taskId())).isZero();
    }

    @Test
    void rescheduleToNowMakesScheduledTasksReadyAndWakesWorkers() {
        PushResult res = ext.varde().push(TaskDraft.builder(QTopic.class, "s").payload("soon").delay(Duration.ofHours(3)).build());
        assertThat(admin().reschedule(Instant.now().plus(ext.clockOffset()).minusSeconds(1), res.taskId())).isEqualTo(1);
        ext.awaitIdle(QTopic.class, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("soon");
    }

    @Test
    void reprioritizeChangesFifoClaimOrderAndRejectsSingularTopics() {
        admin().pause(QTopic.class);
        ext.varde().push(TaskDraft.of(QTopic.class, "one", "one"));
        ext.varde().push(TaskDraft.of(QTopic.class, "two", "two"));
        PushResult three = ext.varde().push(TaskDraft.of(QTopic.class, "three", "three"));

        assertThat(admin().reprioritize(5, three.taskId())).isEqualTo(1);
        Selector two = Selector.builder(QTopic.class).identifier("two").limit(10).build();
        assertThat(admin().reprioritize(two, 3)).isEqualTo(1);
        assertThat(admin().reprioritize(two, 3)).isZero();
        assertThatThrownBy(() -> admin().reprioritize(1 << 16, three.taskId()))
            .isInstanceOf(IllegalArgumentException.class);

        admin().resume(QTopic.class);
        ext.awaitIdle(QTopic.class, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("three", "two", "one");

        admin().pause(SingTopic.class);
        PushResult sing = ext.varde().push(TaskDraft.of(SingTopic.class, "k", "s"));
        assertThatThrownBy(() -> admin().reprioritize(Selector.builder(SingTopic.class).limit(10).build(), 9))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SINGULAR");
        assertThat(admin().reprioritize(9, sing.taskId())).isZero();
        assertThat(admin().queuedTasks(SingTopic.class, null, 0, 10)).extracting(VardeAdmin.QueuedTask::priority).containsOnly(0);
        admin().resume(SingTopic.class);
    }

    @Test
    void bulkAndPerIdVariantsProduceIdenticalRowState() throws Exception {
        admin().pause(QTopic.class);
        admin().pause(QTwinTopic.class);
        List<Long> perId = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            perId.add(ext.varde().push(TaskDraft.builder(QTopic.class, "p" + i).payload("v").delay(Duration.ofMinutes(i)).build()).taskId());
            ext.varde().push(TaskDraft.builder(QTwinTopic.class, "p" + i).payload("v").delay(Duration.ofMinutes(i)).build());
        }
        long[] ids = perId.stream().mapToLong(Long::longValue).toArray();
        Instant runAt = Instant.now().plus(ext.clockOffset()).plus(Duration.ofHours(1));

        assertThat(admin().reschedule(runAt, ids)).isEqualTo(4);
        assertThat(admin().reschedule(Selector.builder(QTwinTopic.class).limit(100).build(), runAt)).isEqualTo(4);
        assertThat(admin().reprioritize(7, ids[0], ids[1])).isEqualTo(2);
        assertThat(admin().reprioritize(Selector.builder(QTwinTopic.class).identifier("p0").limit(100).build(), 7)).isEqualTo(1);
        assertThat(admin().reprioritize(Selector.builder(QTwinTopic.class).identifier("p1").limit(100).build(), 7)).isEqualTo(1);
        assertThat(admin().cancel(ids[3])).isEqualTo(1);
        assertThat(admin().cancel(Selector.builder(QTwinTopic.class).identifier("p3").limit(100).build())).isEqualTo(1);

        assertThat(rowState(QTwinTopic.class)).isEqualTo(rowState(QTopic.class)).hasSize(3);
    }

    @Test
    void bulkActionsSkipRowsLockedByAConcurrentClaim() throws Exception {
        admin().pause(QTopic.class);
        PushResult locked = ext.varde().push(TaskDraft.of(QTopic.class, "l", "locked"));
        ext.varde().push(TaskDraft.of(QTopic.class, "l", "free-1"));
        ext.varde().push(TaskDraft.of(QTopic.class, "l", "free-2"));

        try (Connection claimer = ext.dataSource().getConnection()) {
            claimer.setAutoCommit(false);
            try (PreparedStatement ps = claimer.prepareStatement(
                "SELECT task_id FROM varde.run_queue WHERE task_id = ? FOR UPDATE")) {
                ps.setLong(1, locked.taskId());
                ps.executeQuery().close();
            }
            // Never waits on the row a claim holds, and does not count it
            int cancelled = CompletableFuture
                .supplyAsync(() -> admin().cancel(Selector.builder(QTopic.class).limit(10).build()))
                .get(5, TimeUnit.SECONDS);
            assertThat(cancelled).isEqualTo(2);
            claimer.rollback();
        }
        assertThat(admin().cancel(Selector.builder(QTopic.class).limit(10).build())).isEqualTo(1);
    }

    @Test
    void replayPagesThroughOutcomesByTaskId() {
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(QTopic.class, "rp", "rp-" + i));
        }
        ext.awaitIdle(QTopic.class, Duration.ofSeconds(5));
        qHandled.clear();

        // Pause Q so replayed tasks stay queued while paging and cannot race the completedBetween upper bound
        admin().pause(QTopic.class);
        Instant until = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(1));
        Selector sel = Selector.builder(QTopic.class).outcome(VardeAdmin.Outcome.SUCCEEDED).completedBetween(null, until).limit(2).build();
        VardeAdmin.ReplayResult first = admin().replay(sel);
        assertThat(first.replayed()).isEqualTo(2);
        VardeAdmin.ReplayResult second = admin().replay(sel.withAfterTaskId(first.lastTaskId()));
        assertThat(second.replayed()).isEqualTo(1);
        VardeAdmin.ReplayResult third = admin().replay(sel.withAfterTaskId(second.lastTaskId()));
        assertThat(third).isEqualTo(new VardeAdmin.ReplayResult(0, second.lastTaskId()));

        admin().resume(QTopic.class);
        ext.awaitIdle(QTopic.class, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("rp-0", "rp-1", "rp-2");
    }

    @Test
    void auditedDiscardRecordsReasonAndActorWhilePreservingLastError() {
        long byId = ext.varde().push(TaskDraft.of(DlTopic.class, "audit-id", "err-id")).taskId();
        long byTopic = ext.varde().push(TaskDraft.of(DlTopic.class, "audit-topic", "err-topic")).taskId();
        long bySel = ext.varde().push(TaskDraft.of(DlTopic.class, "audit-sel", "err-sel")).taskId();
        long plain = ext.varde().push(TaskDraft.of(DlTopic.class, "audit-plain", "err-plain")).taskId();
        ext.awaitIdle(DlTopic.class, Duration.ofSeconds(5));

        assertThat(admin().discardDeadLetters("duplicate invoice", "alice@example.com", byId)).isEqualTo(1);
        assertThat(admin().discardDeadLetters("bulk-dl", "fixed manually", "bob@example.com", byTopic)).isEqualTo(1);
        Selector sel = Selector.builder(DlTopic.class).identifier("audit-sel").limit(10).build();
        assertThat(admin().discardDeadLetters(sel, "obsolete after migration", "carol@example.com")).isEqualTo(1);
        assertThat(admin().discardDeadLetters(plain)).isEqualTo(1);

        VardeAdmin.TaskSummary idSummary = admin().find(byId).orElseThrow();
        assertThat(idSummary.state()).isEqualTo("discarded");
        assertThat(idSummary.discardReason()).isEqualTo("duplicate invoice");
        assertThat(idSummary.discardedBy()).isEqualTo("alice@example.com");
        assertThat(idSummary.lastError()).contains("downstream err-id");

        VardeAdmin.TaskSummary topicSummary = admin().find(byTopic).orElseThrow();
        assertThat(topicSummary.discardReason()).isEqualTo("fixed manually");
        assertThat(topicSummary.discardedBy()).isEqualTo("bob@example.com");

        VardeAdmin.TaskSummary selSummary = admin().searchByIdentifier("audit-sel", 10).getFirst();
        assertThat(selSummary.discardReason()).isEqualTo("obsolete after migration");
        assertThat(selSummary.discardedBy()).isEqualTo("carol@example.com");

        VardeAdmin.TaskSummary plainSummary = admin().find(plain).orElseThrow();
        assertThat(plainSummary.discardReason()).isNull();
        assertThat(plainSummary.discardedBy()).isNull();

        List<VardeAdmin.CompletedTask> outcomes = admin().recentOutcomes(DlTopic.class, 10);
        VardeAdmin.CompletedTask byIdOutcome = outcomes.stream()
            .filter(o -> o.taskId() == byId)
            .findFirst()
            .orElseThrow();
        assertThat(byIdOutcome.discardReason()).isEqualTo("duplicate invoice");
        assertThat(byIdOutcome.discardedBy()).isEqualTo("alice@example.com");
        assertThat(byIdOutcome.lastError()).contains("downstream err-id");
    }

    @Test
    void selectorsAreBoundedAndRejectFiltersThatDoNotApply() {
        assertThatThrownBy(() -> Selector.builder(QTopic.class).build()).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Selector.builder(QTopic.class).limit(Selector.MAX_LIMIT + 1).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> admin().cancel(Selector.builder(QTopic.class).errorContains("x").limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("errorContains");
        assertThatThrownBy(() -> admin().reviveDeadLetters(Selector.builder(DlTopic.class).state(QueueState.READY).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("state");
        assertThatThrownBy(() -> admin().runNow(Selector.builder(QTopic.class).deadAfter(Instant.EPOCH).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dead");
        assertThatThrownBy(() -> admin().replay(Selector.builder(QTopic.class).deadAfter(Instant.EPOCH).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(admin().cancel(Selector.builder("no-such-topic").limit(1).build())).isZero();
    }

    /** Queue rows of a topic as (identifier, state, priority, run_at offset from created_at) in identifier order. */
    private List<String> rowState(Class<? extends TopicSpec<?>> topic) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT q.identifier, CASE WHEN q.node_id IS NOT NULL THEN 1 ELSE q.stage END, q.priority, q.run_at, q.claims, q.cancel_requested_at IS NOT NULL
                 FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id
                 WHERE t.name = ? ORDER BY q.identifier""")) {
            ps.setString(1, SpecResolver.topicName(topic));
            List<String> out = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(rs.getString(1) + " s" + rs.getShort(2) + " p" + rs.getShort(3) + " run="
                        + rs.getTimestamp(4).toInstant() + " c" + rs.getInt(5) + " cancel=" + rs.getBoolean(6));
                }
            }
            return out;
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
