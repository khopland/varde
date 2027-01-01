package io.github.khopland.varde.junit;


import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.ReplayResult;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicRef;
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
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Selector-based bulk {@link VardeAdmin} mutations: limits, filters, topic isolation, wake-ups and row parity. */
class AdminBulkSelectorTest {

    static final TopicRef<String> DL_TOPIC = TopicRef.of("bulk-dl", String.class);
    interface DlTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DL_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    static final TopicRef<String> DL_OTHER_TOPIC = TopicRef.of("bulk-dl-other", String.class);
    interface DlOtherTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DL_OTHER_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    static final TopicRef<String> Q_TOPIC = TopicRef.of("bulk-q", String.class);
    interface QTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return Q_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    static final TopicRef<String> Q_TWIN_TOPIC = TopicRef.of("bulk-q-twin", String.class);
    interface QTwinTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return Q_TWIN_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fifo(o);
        }
    }

    static final TopicRef<String> SING_TOPIC = TopicRef.of("bulk-sing", String.class);
    interface SingTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return SING_TOPIC; }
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
            ext.varde().push(TaskDraft.of(DL_TOPIC, "acct-a", "timeout-" + i));
        }
        for (int i = 0; i < 2; i++) {
            ext.varde().push(TaskDraft.of(DL_TOPIC, "acct-a", "refused-" + i));
            ext.varde().push(TaskDraft.of(DL_TOPIC, "acct-b", "timeout-b" + i));
            ext.varde().push(TaskDraft.of(DL_OTHER_TOPIC, "acct-a", "timeout-o" + i));
        }
        ext.awaitIdle(DL_TOPIC, Duration.ofSeconds(5));
        ext.awaitIdle(DL_OTHER_TOPIC, Duration.ofSeconds(5));
        assertThat(admin().topic(DL_TOPIC).stats().deadLetter()).isEqualTo(9);
        healthy.set(true);

        TaskSelector sel = TaskSelector.builder(DL_TOPIC).identifier("acct-a").errorContains("timeout").limit(2).build();
        List<Integer> batches = new ArrayList<>();
        int n;
        while ((n = admin().tasks(sel).revive()) > 0) {
            batches.add(n);
        }
        assertThat(batches).containsExactly(2, 2, 1);

        ext.awaitIdle(DL_TOPIC, Duration.ofSeconds(5));
        assertThat(dlHandled).containsExactlyInAnyOrder("timeout-0", "timeout-1", "timeout-2", "timeout-3", "timeout-4");
        // Other identifiers, other error texts, and other topics were left alone
        assertThat(admin().topic(DL_TOPIC).deadLetters(0, 100)).extracting(DeadLetterTask::identifier)
            .containsExactlyInAnyOrder("acct-a", "acct-a", "acct-b", "acct-b");
        assertThat(admin().topic(DL_OTHER_TOPIC).stats().deadLetter()).isEqualTo(2);
    }

    @Test
    void bulkDiscardHonoursDeadTimeBoundsAndDeadLettersPageByTaskId() {
        for (int i = 0; i < 4; i++) {
            ext.varde().push(TaskDraft.of(DL_TOPIC, "early", "early-" + i));
        }
        ext.awaitIdle(DL_TOPIC, Duration.ofSeconds(5));
        Instant boundary = admin().topic(DL_TOPIC).deadLetters(10).getFirst().deadAt().plus(Duration.ofMinutes(1));
        ext.advanceClock(Duration.ofHours(1));
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(DL_TOPIC, "late", "late-" + i));
        }
        ext.awaitIdle(DL_TOPIC, Duration.ofSeconds(5));

        // Keyset pages in ascending task-id order
        List<Long> paged = new ArrayList<>();
        long after = 0;
        List<DeadLetterTask> page;
        while (!(page = admin().topic(DL_TOPIC).deadLetters(after, 3)).isEmpty()) {
            assertThat(page.size()).isLessThanOrEqualTo(3);
            page.forEach(d -> paged.add(d.taskId()));
            after = page.getLast().taskId();
        }
        assertThat(paged).hasSize(7).isSorted();

        TaskSelector early = TaskSelector.builder("bulk-dl").deadBefore(boundary).limit(TaskSelector.MAX_LIMIT).build();
        assertThat(admin().tasks(early).discard()).isEqualTo(4);
        assertThat(admin().tasks(early).discard()).isZero();
        assertThat(admin().topic(DL_TOPIC).deadLetters(0, 100)).extracting(DeadLetterTask::identifier)
            .containsOnly("late");
        assertThat(admin().topic(DL_TOPIC).recentOutcomes(10)).extracting(CompletedTask::outcome)
            .containsOnly(TaskOutcome.DISCARDED).hasSize(4);
    }

    @Test
    void bulkCancelAndRunNowHonourStateCreatedTimeAndTopicIsolation() {
        admin().topic(Q_TOPIC).pause();
        admin().topic(Q_TWIN_TOPIC).pause();
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(Q_TOPIC, "x", "ready-" + i));
            ext.varde().push(TaskDraft.builder(Q_TOPIC, "x").payload("later-" + i).delay(Duration.ofHours(2)).build());
            ext.varde().push(TaskDraft.of(Q_TWIN_TOPIC, "x", "twin-" + i));
        }
        Instant boundary = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(1));
        ext.advanceClock(Duration.ofHours(1));
        PushResult newer = ext.varde().push(TaskDraft.builder(Q_TOPIC, "x").payload("newer").delay(Duration.ofHours(2)).build());

        // runNow only touches scheduled tasks created before the boundary
        TaskSelector oldScheduled = TaskSelector.builder(Q_TOPIC).createdBefore(boundary).limit(2).build();
        assertThat(admin().tasks(oldScheduled).runNow()).isEqualTo(2);
        assertThat(admin().tasks(oldScheduled).runNow()).isEqualTo(1);
        assertThat(admin().tasks(oldScheduled).runNow()).isZero();
        assertThat(admin().topic(Q_TOPIC).stats().scheduled()).isEqualTo(1);
        assertThat(admin().find(newer.taskId()).orElseThrow().state()).isEqualTo("scheduled");

        TaskSelector ready = TaskSelector.builder(Q_TOPIC).state(QueueState.READY).limit(4).build();
        assertThat(admin().tasks(ready).cancel()).isEqualTo(4);
        assertThat(admin().tasks(ready).cancel()).isEqualTo(2);
        assertThat(admin().tasks(ready).cancel()).isZero();
        assertThat(admin().topic(Q_TOPIC).stats()).isEqualTo(new TopicStats(0, 0, 1, 0, 0));
        assertThat(admin().topic(Q_TWIN_TOPIC).stats().ready()).isEqualTo(3);
        assertThat(admin().topic(Q_TOPIC).recentOutcomes(10)).extracting(CompletedTask::outcome)
            .containsOnly(TaskOutcome.CANCELLED).hasSize(6);
    }

    @Test
    void rescheduleMovesRunTimeAndTaskIsClaimedOnlyAfterIt() {
        admin().topic(Q_TOPIC).pause();
        ext.varde().push(TaskDraft.of(Q_TOPIC, "r", "one"));
        PushResult two = ext.varde().push(TaskDraft.of(Q_TOPIC, "r", "two"));
        // Postgres keeps microseconds (rounding the rest), so compare at the precision it stores
        Instant runAt = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(30)).truncatedTo(ChronoUnit.MICROS);

        TaskSelector sel = TaskSelector.builder(Q_TOPIC).identifier("r").limit(10).build();
        assertThat(admin().tasks(sel).reschedule(runAt)).isEqualTo(2);
        assertThat(admin().tasks(sel).reschedule(runAt)).isZero(); // already there: a bulk loop terminates
        assertThat(admin().topic(Q_TOPIC).queuedTasks(QueueState.SCHEDULED, 0, 10))
            .extracting(QueuedTask::runAt).containsOnly(runAt);

        admin().topic(Q_TOPIC).resume();
        sleep(200);
        assertThat(qHandled).isEmpty();

        ext.advanceClock(Duration.ofMinutes(31));
        ext.awaitIdle(Q_TOPIC, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("one", "two");

        // Finished tasks are never touched
        assertThat(admin().tasks(two.taskId()).reschedule(Instant.EPOCH)).isZero();
    }

    @Test
    void rescheduleToNowMakesScheduledTasksReadyAndWakesWorkers() {
        PushResult res = ext.varde().push(TaskDraft.builder(Q_TOPIC, "s").payload("soon").delay(Duration.ofHours(3)).build());
        assertThat(admin().tasks(res.taskId()).reschedule(Instant.now().plus(ext.clockOffset()).minusSeconds(1))).isEqualTo(1);
        ext.awaitIdle(Q_TOPIC, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("soon");
    }

    @Test
    void reprioritizeChangesFifoClaimOrderAndRejectsSingularTopics() {
        admin().topic(Q_TOPIC).pause();
        ext.varde().push(TaskDraft.of(Q_TOPIC, "one", "one"));
        ext.varde().push(TaskDraft.of(Q_TOPIC, "two", "two"));
        PushResult three = ext.varde().push(TaskDraft.of(Q_TOPIC, "three", "three"));

        assertThat(admin().tasks(three.taskId()).reprioritize(5)).isEqualTo(1);
        TaskSelector two = TaskSelector.builder(Q_TOPIC).identifier("two").limit(10).build();
        assertThat(admin().tasks(two).reprioritize(3)).isEqualTo(1);
        assertThat(admin().tasks(two).reprioritize(3)).isZero();
        assertThatThrownBy(() -> admin().tasks(three.taskId()).reprioritize(1 << 16))
            .isInstanceOf(IllegalArgumentException.class);

        admin().topic(Q_TOPIC).resume();
        ext.awaitIdle(Q_TOPIC, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("three", "two", "one");

        admin().topic(SING_TOPIC).pause();
        PushResult sing = ext.varde().push(TaskDraft.of(SING_TOPIC, "k", "s"));
        assertThatThrownBy(() -> admin().tasks(TaskSelector.builder(SING_TOPIC).limit(10).build()).reprioritize(9))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SINGULAR");
        assertThat(admin().tasks(sing.taskId()).reprioritize(9)).isZero();
        assertThat(admin().topic(SING_TOPIC).queuedTasks(null, 0, 10))
            .extracting(QueuedTask::priority).containsOnly(0);
        admin().topic(SING_TOPIC).resume();
    }

    @Test
    void bulkAndPerIdVariantsProduceIdenticalRowState() throws Exception {
        admin().topic(Q_TOPIC).pause();
        admin().topic(Q_TWIN_TOPIC).pause();
        List<Long> perId = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            perId.add(ext.varde().push(TaskDraft.builder(Q_TOPIC, "p" + i).payload("v").delay(Duration.ofMinutes(i)).build()).taskId());
            ext.varde().push(TaskDraft.builder(Q_TWIN_TOPIC, "p" + i).payload("v").delay(Duration.ofMinutes(i)).build());
        }
        long[] ids = perId.stream().mapToLong(Long::longValue).toArray();
        Instant runAt = Instant.now().plus(ext.clockOffset()).plus(Duration.ofHours(1));

        assertThat(admin().tasks(ids).reschedule(runAt)).isEqualTo(4);
        assertThat(admin().tasks(TaskSelector.builder(Q_TWIN_TOPIC).limit(100).build()).reschedule(runAt)).isEqualTo(4);
        assertThat(admin().tasks(ids[0], ids[1]).reprioritize(7)).isEqualTo(2);
        assertThat(admin().tasks(TaskSelector.builder(Q_TWIN_TOPIC).identifier("p0").limit(100).build()).reprioritize(7))
            .isEqualTo(1);
        assertThat(admin().tasks(TaskSelector.builder(Q_TWIN_TOPIC).identifier("p1").limit(100).build()).reprioritize(7))
            .isEqualTo(1);
        assertThat(admin().tasks(ids[3]).cancel()).isEqualTo(1);
        assertThat(admin().tasks(TaskSelector.builder(Q_TWIN_TOPIC).identifier("p3").limit(100).build()).cancel()).isEqualTo(1);

        assertThat(rowState(Q_TWIN_TOPIC)).isEqualTo(rowState(Q_TOPIC)).hasSize(3);
    }

    @Test
    void bulkActionsSkipRowsLockedByAConcurrentClaim() throws Exception {
        admin().topic(Q_TOPIC).pause();
        PushResult locked = ext.varde().push(TaskDraft.of(Q_TOPIC, "l", "locked"));
        ext.varde().push(TaskDraft.of(Q_TOPIC, "l", "free-1"));
        ext.varde().push(TaskDraft.of(Q_TOPIC, "l", "free-2"));

        try (Connection claimer = ext.dataSource().getConnection()) {
            claimer.setAutoCommit(false);
            try (PreparedStatement ps = claimer.prepareStatement(
                "SELECT task_id FROM varde.run_queue WHERE task_id = ? FOR UPDATE")) {
                ps.setLong(1, locked.taskId());
                ps.executeQuery().close();
            }
            // Never waits on the row a claim holds, and does not count it
            int cancelled = CompletableFuture
                .supplyAsync(() -> admin().tasks(TaskSelector.builder(Q_TOPIC).limit(10).build()).cancel())
                .get(5, TimeUnit.SECONDS);
            assertThat(cancelled).isEqualTo(2);
            claimer.rollback();
        }
        assertThat(admin().tasks(TaskSelector.builder(Q_TOPIC).limit(10).build()).cancel()).isEqualTo(1);
    }

    @Test
    void replayPagesThroughOutcomesByTaskId() {
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(Q_TOPIC, "rp", "rp-" + i));
        }
        ext.awaitIdle(Q_TOPIC, Duration.ofSeconds(5));
        qHandled.clear();

        // Pause Q so replayed tasks stay queued while paging and cannot race the completedBetween upper bound
        admin().topic(Q_TOPIC).pause();
        Instant until = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(1));
        TaskSelector sel = TaskSelector.builder(Q_TOPIC).outcome(TaskOutcome.SUCCEEDED)
            .completedBetween(null, until).limit(2).build();
        ReplayResult first = admin().replay(sel);
        assertThat(first.replayed()).isEqualTo(2);
        ReplayResult second = admin().replay(sel.withAfterTaskId(first.lastTaskId()));
        assertThat(second.replayed()).isEqualTo(1);
        ReplayResult third = admin().replay(sel.withAfterTaskId(second.lastTaskId()));
        assertThat(third).isEqualTo(new ReplayResult(0, second.lastTaskId()));

        admin().topic(Q_TOPIC).resume();
        ext.awaitIdle(Q_TOPIC, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("rp-0", "rp-1", "rp-2");
    }

    @Test
    void auditedDiscardRecordsReasonAndActorWhilePreservingLastError() {
        long byId = ext.varde().push(TaskDraft.of(DL_TOPIC, "audit-id", "err-id")).taskId();
        long byTopic = ext.varde().push(TaskDraft.of(DL_TOPIC, "audit-topic", "err-topic")).taskId();
        long bySel = ext.varde().push(TaskDraft.of(DL_TOPIC, "audit-sel", "err-sel")).taskId();
        long plain = ext.varde().push(TaskDraft.of(DL_TOPIC, "audit-plain", "err-plain")).taskId();
        ext.awaitIdle(DL_TOPIC, Duration.ofSeconds(5));

        assertThat(admin().tasks(byId).discard("duplicate invoice", "alice@example.com")).isEqualTo(1);
        assertThat(admin().topic("bulk-dl").tasks(byTopic).discard("fixed manually", "bob@example.com")).isEqualTo(1);
        TaskSelector sel = TaskSelector.builder(DL_TOPIC).identifier("audit-sel").limit(10).build();
        assertThat(admin().tasks(sel).discard("obsolete after migration", "carol@example.com")).isEqualTo(1);
        assertThat(admin().tasks(plain).discard()).isEqualTo(1);

        TaskSummary idSummary = admin().find(byId).orElseThrow();
        assertThat(idSummary.state()).isEqualTo("discarded");
        assertThat(idSummary.discardReason()).isEqualTo("duplicate invoice");
        assertThat(idSummary.discardedBy()).isEqualTo("alice@example.com");
        assertThat(idSummary.lastError()).contains("downstream err-id");

        TaskSummary topicSummary = admin().find(byTopic).orElseThrow();
        assertThat(topicSummary.discardReason()).isEqualTo("fixed manually");
        assertThat(topicSummary.discardedBy()).isEqualTo("bob@example.com");

        TaskSummary selSummary = admin().searchByIdentifier("audit-sel", 10).getFirst();
        assertThat(selSummary.discardReason()).isEqualTo("obsolete after migration");
        assertThat(selSummary.discardedBy()).isEqualTo("carol@example.com");

        TaskSummary plainSummary = admin().find(plain).orElseThrow();
        assertThat(plainSummary.discardReason()).isNull();
        assertThat(plainSummary.discardedBy()).isNull();

        List<CompletedTask> outcomes = admin().topic(DL_TOPIC).recentOutcomes(10);
        CompletedTask byIdOutcome = outcomes.stream()
            .filter(o -> o.taskId() == byId)
            .findFirst()
            .orElseThrow();
        assertThat(byIdOutcome.discardReason()).isEqualTo("duplicate invoice");
        assertThat(byIdOutcome.discardedBy()).isEqualTo("alice@example.com");
        assertThat(byIdOutcome.lastError()).contains("downstream err-id");
    }

    @Test
    void selectorsAreBoundedAndRejectFiltersThatDoNotApply() {
        assertThatThrownBy(() -> TaskSelector.builder(Q_TOPIC).build()).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TaskSelector.builder(Q_TOPIC).limit(TaskSelector.MAX_LIMIT + 1).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> admin().tasks(TaskSelector.builder(Q_TOPIC).errorContains("x").limit(1).build()).cancel())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("errorContains");
        assertThatThrownBy(() -> admin().tasks(TaskSelector.builder(DL_TOPIC).state(QueueState.READY).limit(1).build()).revive())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("state");
        assertThatThrownBy(() -> admin().tasks(TaskSelector.builder(Q_TOPIC).deadAfter(Instant.EPOCH).limit(1).build()).runNow())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dead");
        assertThatThrownBy(() -> admin().replay(TaskSelector.builder(Q_TOPIC).deadAfter(Instant.EPOCH).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(admin().tasks(TaskSelector.builder("no-such-topic").limit(1).build()).cancel()).isZero();
    }

    /** Queue rows of a topic as (identifier, state, priority, run_at offset from created_at) in identifier order. */
    private List<String> rowState(TopicRef<?> topic) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT q.identifier, CASE WHEN q.node_id IS NOT NULL THEN 1 ELSE q.stage END, q.priority, q.run_at, q.claims, q.cancel_requested_at IS NOT NULL
                 FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id
                 WHERE t.name = ? ORDER BY q.identifier""")) {
            ps.setString(1, topic.name());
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
