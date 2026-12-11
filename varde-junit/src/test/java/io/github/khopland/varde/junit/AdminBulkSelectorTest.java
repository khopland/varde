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
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.Selector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Selector-based bulk {@link VardeAdmin} mutations: limits, filters, topic isolation, wake-ups and row parity. */
class AdminBulkSelectorTest {

    private static final TopicRef<String> DL = TopicRef.of("bulk-dl", String.class);
    private static final TopicRef<String> DL_OTHER = TopicRef.of("bulk-dl-other", String.class);
    private static final TopicRef<String> Q = TopicRef.of("bulk-q", String.class);
    private static final TopicRef<String> Q_TWIN = TopicRef.of("bulk-q-twin", String.class);
    private static final TopicRef<String> SING = TopicRef.of("bulk-sing", String.class);

    private final AtomicBoolean healthy = new AtomicBoolean(false);
    private final List<String> dlHandled = new CopyOnWriteArrayList<>();
    private final List<String> qHandled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .topic(DL, fifo(), task -> {
            if (!healthy.get()) {
                // The payload names the error, so tests can filter dead letters by error text
                return Decision.deadLetter(new IllegalStateException("downstream " + task.payload()));
            }
            dlHandled.add(task.payload());
            return Decision.success();
        })
        .topic(DL_OTHER, fifo(), task -> Decision.deadLetter(new IllegalStateException("downstream " + task.payload())))
        .topic(Q, fifo(), task -> {
            qHandled.add(task.payload());
            return Decision.success();
        })
        .topic(Q_TWIN, fifo(), task -> Decision.success())
        .topic(SING, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> Decision.success())
    );

    private static TopicOptions fifo() {
        return TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.none())
            .build();
    }

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    @Test
    void bulkReviveHonoursLimitIdentifierErrorFilterAndTopicIsolationThenWakesWorkers() {
        for (int i = 0; i < 5; i++) {
            ext.varde().push(TaskDraft.of(DL, "acct-a", "timeout-" + i));
        }
        for (int i = 0; i < 2; i++) {
            ext.varde().push(TaskDraft.of(DL, "acct-a", "refused-" + i));
            ext.varde().push(TaskDraft.of(DL, "acct-b", "timeout-b" + i));
            ext.varde().push(TaskDraft.of(DL_OTHER, "acct-a", "timeout-o" + i));
        }
        ext.awaitIdle(DL, Duration.ofSeconds(5));
        ext.awaitIdle(DL_OTHER, Duration.ofSeconds(5));
        assertThat(admin().stats(DL).deadLetter()).isEqualTo(9);
        healthy.set(true);

        Selector sel = Selector.builder(DL).identifier("acct-a").errorContains("timeout").limit(2).build();
        List<Integer> batches = new ArrayList<>();
        int n;
        while ((n = admin().reviveDeadLetters(sel)) > 0) {
            batches.add(n);
        }
        assertThat(batches).containsExactly(2, 2, 1);

        ext.awaitIdle(DL, Duration.ofSeconds(5));
        assertThat(dlHandled).containsExactlyInAnyOrder("timeout-0", "timeout-1", "timeout-2", "timeout-3", "timeout-4");
        // Other identifiers, other error texts, and other topics were left alone
        assertThat(admin().deadLetters(DL, 0, 100)).extracting(VardeAdmin.DeadLetterTask::identifier)
            .containsExactlyInAnyOrder("acct-a", "acct-a", "acct-b", "acct-b");
        assertThat(admin().stats(DL_OTHER).deadLetter()).isEqualTo(2);
    }

    @Test
    void bulkDiscardHonoursDeadTimeBoundsAndDeadLettersPageByTaskId() {
        for (int i = 0; i < 4; i++) {
            ext.varde().push(TaskDraft.of(DL, "early", "early-" + i));
        }
        ext.awaitIdle(DL, Duration.ofSeconds(5));
        Instant boundary = admin().deadLetters(DL, 10).getFirst().deadAt().plus(Duration.ofMinutes(1));
        ext.advanceClock(Duration.ofHours(1));
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(DL, "late", "late-" + i));
        }
        ext.awaitIdle(DL, Duration.ofSeconds(5));

        // Keyset pages in ascending task-id order
        List<Long> paged = new ArrayList<>();
        long after = 0;
        List<VardeAdmin.DeadLetterTask> page;
        while (!(page = admin().deadLetters(DL, after, 3)).isEmpty()) {
            assertThat(page.size()).isLessThanOrEqualTo(3);
            page.forEach(d -> paged.add(d.taskId()));
            after = page.getLast().taskId();
        }
        assertThat(paged).hasSize(7).isSorted();

        Selector early = Selector.builder(DL.name()).deadBefore(boundary).limit(Selector.MAX_LIMIT).build();
        assertThat(admin().discardDeadLetters(early)).isEqualTo(4);
        assertThat(admin().discardDeadLetters(early)).isZero();
        assertThat(admin().deadLetters(DL, 0, 100)).extracting(VardeAdmin.DeadLetterTask::identifier)
            .containsOnly("late");
        assertThat(admin().recentOutcomes(DL, 10)).extracting(VardeAdmin.CompletedTask::outcome)
            .containsOnly(VardeAdmin.Outcome.DISCARDED).hasSize(4);
    }

    @Test
    void bulkCancelAndRunNowHonourStateCreatedTimeAndTopicIsolation() {
        admin().pause(Q);
        admin().pause(Q_TWIN);
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(Q, "x", "ready-" + i));
            ext.varde().push(TaskDraft.builder(Q, "x").payload("later-" + i).delay(Duration.ofHours(2)).build());
            ext.varde().push(TaskDraft.of(Q_TWIN, "x", "twin-" + i));
        }
        Instant boundary = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(1));
        ext.advanceClock(Duration.ofHours(1));
        PushResult newer = ext.varde().push(TaskDraft.builder(Q, "x").payload("newer").delay(Duration.ofHours(2)).build());

        // runNow only touches scheduled tasks created before the boundary
        Selector oldScheduled = Selector.builder(Q).createdBefore(boundary).limit(2).build();
        assertThat(admin().runNow(oldScheduled)).isEqualTo(2);
        assertThat(admin().runNow(oldScheduled)).isEqualTo(1);
        assertThat(admin().runNow(oldScheduled)).isZero();
        assertThat(admin().stats(Q).scheduled()).isEqualTo(1);
        assertThat(admin().find(newer.taskId()).orElseThrow().state()).isEqualTo("scheduled");

        Selector ready = Selector.builder(Q).state(QueueState.READY).limit(4).build();
        assertThat(admin().cancel(ready)).isEqualTo(4);
        assertThat(admin().cancel(ready)).isEqualTo(2);
        assertThat(admin().cancel(ready)).isZero();
        assertThat(admin().stats(Q)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 1, 0));
        assertThat(admin().stats(Q_TWIN).ready()).isEqualTo(3);
        assertThat(admin().recentOutcomes(Q, 10)).extracting(VardeAdmin.CompletedTask::outcome)
            .containsOnly(VardeAdmin.Outcome.CANCELLED).hasSize(6);
    }

    @Test
    void rescheduleMovesRunTimeAndTaskIsClaimedOnlyAfterIt() {
        admin().pause(Q);
        ext.varde().push(TaskDraft.of(Q, "r", "one"));
        PushResult two = ext.varde().push(TaskDraft.of(Q, "r", "two"));
        // Postgres keeps microseconds (rounding the rest), so compare at the precision it stores
        Instant runAt = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(30)).truncatedTo(ChronoUnit.MICROS);

        Selector sel = Selector.builder(Q).identifier("r").limit(10).build();
        assertThat(admin().reschedule(sel, runAt)).isEqualTo(2);
        assertThat(admin().reschedule(sel, runAt)).isZero(); // already there: a bulk loop terminates
        assertThat(admin().queuedTasks(Q, QueueState.SCHEDULED, 0, 10))
            .extracting(VardeAdmin.QueuedTask::runAt).containsOnly(runAt);

        admin().resume(Q);
        sleep(200);
        assertThat(qHandled).isEmpty();

        ext.advanceClock(Duration.ofMinutes(31));
        ext.awaitIdle(Q, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("one", "two");

        // Finished tasks are never touched
        assertThat(admin().reschedule(Instant.EPOCH, two.taskId())).isZero();
    }

    @Test
    void rescheduleToNowMakesScheduledTasksReadyAndWakesWorkers() {
        PushResult res = ext.varde().push(TaskDraft.builder(Q, "s").payload("soon").delay(Duration.ofHours(3)).build());
        assertThat(admin().reschedule(Instant.now().plus(ext.clockOffset()).minusSeconds(1), res.taskId())).isEqualTo(1);
        ext.awaitIdle(Q, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("soon");
    }

    @Test
    void reprioritizeChangesFifoClaimOrderAndRejectsSingularTopics() {
        admin().pause(Q);
        ext.varde().push(TaskDraft.of(Q, "one", "one"));
        ext.varde().push(TaskDraft.of(Q, "two", "two"));
        PushResult three = ext.varde().push(TaskDraft.of(Q, "three", "three"));

        assertThat(admin().reprioritize(5, three.taskId())).isEqualTo(1);
        Selector two = Selector.builder(Q).identifier("two").limit(10).build();
        assertThat(admin().reprioritize(two, 3)).isEqualTo(1);
        assertThat(admin().reprioritize(two, 3)).isZero();
        assertThatThrownBy(() -> admin().reprioritize(1 << 16, three.taskId()))
            .isInstanceOf(IllegalArgumentException.class);

        admin().resume(Q);
        ext.awaitIdle(Q, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("three", "two", "one");

        admin().pause(SING);
        PushResult sing = ext.varde().push(TaskDraft.of(SING, "k", "s"));
        assertThatThrownBy(() -> admin().reprioritize(Selector.builder(SING).limit(10).build(), 9))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SINGULAR");
        assertThat(admin().reprioritize(9, sing.taskId())).isZero();
        assertThat(admin().queuedTasks(SING, null, 0, 10)).extracting(VardeAdmin.QueuedTask::priority).containsOnly(0);
        admin().resume(SING);
    }

    @Test
    void bulkAndPerIdVariantsProduceIdenticalRowState() throws Exception {
        admin().pause(Q);
        admin().pause(Q_TWIN);
        List<Long> perId = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            perId.add(ext.varde().push(TaskDraft.builder(Q, "p" + i).payload("v").delay(Duration.ofMinutes(i)).build()).taskId());
            ext.varde().push(TaskDraft.builder(Q_TWIN, "p" + i).payload("v").delay(Duration.ofMinutes(i)).build());
        }
        long[] ids = perId.stream().mapToLong(Long::longValue).toArray();
        Instant runAt = Instant.now().plus(ext.clockOffset()).plus(Duration.ofHours(1));

        assertThat(admin().reschedule(runAt, ids)).isEqualTo(4);
        assertThat(admin().reschedule(Selector.builder(Q_TWIN).limit(100).build(), runAt)).isEqualTo(4);
        assertThat(admin().reprioritize(7, ids[0], ids[1])).isEqualTo(2);
        assertThat(admin().reprioritize(Selector.builder(Q_TWIN).identifier("p0").limit(100).build(), 7)).isEqualTo(1);
        assertThat(admin().reprioritize(Selector.builder(Q_TWIN).identifier("p1").limit(100).build(), 7)).isEqualTo(1);
        assertThat(admin().cancel(ids[3])).isEqualTo(1);
        assertThat(admin().cancel(Selector.builder(Q_TWIN).identifier("p3").limit(100).build())).isEqualTo(1);

        assertThat(rowState(Q_TWIN)).isEqualTo(rowState(Q)).hasSize(3);
    }

    @Test
    void bulkActionsSkipRowsLockedByAConcurrentClaim() throws Exception {
        admin().pause(Q);
        PushResult locked = ext.varde().push(TaskDraft.of(Q, "l", "locked"));
        ext.varde().push(TaskDraft.of(Q, "l", "free-1"));
        ext.varde().push(TaskDraft.of(Q, "l", "free-2"));

        try (Connection claimer = ext.dataSource().getConnection()) {
            claimer.setAutoCommit(false);
            try (PreparedStatement ps = claimer.prepareStatement(
                "SELECT task_id FROM varde.run_queue WHERE task_id = ? FOR UPDATE")) {
                ps.setLong(1, locked.taskId());
                ps.executeQuery().close();
            }
            // Never waits on the row a claim holds, and does not count it
            int cancelled = CompletableFuture
                .supplyAsync(() -> admin().cancel(Selector.builder(Q).limit(10).build()))
                .get(5, TimeUnit.SECONDS);
            assertThat(cancelled).isEqualTo(2);
            claimer.rollback();
        }
        assertThat(admin().cancel(Selector.builder(Q).limit(10).build())).isEqualTo(1);
    }

    @Test
    void replayPagesThroughOutcomesByTaskId() {
        for (int i = 0; i < 3; i++) {
            ext.varde().push(TaskDraft.of(Q, "rp", "rp-" + i));
        }
        ext.awaitIdle(Q, Duration.ofSeconds(5));
        qHandled.clear();

        // Pause Q so replayed tasks stay queued while paging and cannot race the completedBetween upper bound
        admin().pause(Q);
        Instant until = Instant.now().plus(ext.clockOffset()).plus(Duration.ofMinutes(1));
        Selector sel = Selector.builder(Q).outcome(VardeAdmin.Outcome.SUCCEEDED).completedBetween(null, until).limit(2).build();
        VardeAdmin.ReplayResult first = admin().replay(sel);
        assertThat(first.replayed()).isEqualTo(2);
        VardeAdmin.ReplayResult second = admin().replay(sel.withAfterTaskId(first.lastTaskId()));
        assertThat(second.replayed()).isEqualTo(1);
        VardeAdmin.ReplayResult third = admin().replay(sel.withAfterTaskId(second.lastTaskId()));
        assertThat(third).isEqualTo(new VardeAdmin.ReplayResult(0, second.lastTaskId()));

        admin().resume(Q);
        ext.awaitIdle(Q, Duration.ofSeconds(5));
        assertThat(qHandled).containsExactly("rp-0", "rp-1", "rp-2");
    }

    @Test
    void selectorsAreBoundedAndRejectFiltersThatDoNotApply() {
        assertThatThrownBy(() -> Selector.builder(Q).build()).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Selector.builder(Q).limit(Selector.MAX_LIMIT + 1).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> admin().cancel(Selector.builder(Q).errorContains("x").limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("errorContains");
        assertThatThrownBy(() -> admin().reviveDeadLetters(Selector.builder(DL).state(QueueState.READY).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("state");
        assertThatThrownBy(() -> admin().runNow(Selector.builder(Q).deadAfter(Instant.EPOCH).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dead");
        assertThatThrownBy(() -> admin().replay(Selector.builder(Q).deadAfter(Instant.EPOCH).limit(1).build()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(admin().cancel(Selector.builder("no-such-topic").limit(1).build())).isZero();
    }

    /** Queue rows of a topic as (identifier, state, priority, run_at offset from created_at) in identifier order. */
    private List<String> rowState(TopicRef<?> topic) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT q.identifier, q.state, q.priority, q.run_at, q.claims, q.cancel_requested_at IS NOT NULL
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
