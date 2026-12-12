package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

/** {@link InMemoryVarde}: queue rules, retries, the clock and the inspection helpers, without a database. */
class InMemoryVardeTest {

    private static final TopicRef<String> JOBS = TopicRef.of("mem-jobs", String.class);
    private static final TopicRef<String> NEXT = TopicRef.of("mem-next", String.class);
    private static final TopicRef<String> LEAF = TopicRef.of("mem-leaf", String.class);
    private static final Instant START = InMemoryVarde.DEFAULT_START;

    private static TopicOptions.Builder options() {
        return TopicOptions.builder().batchSize(10).concurrency(10);
    }

    @Test
    void fifoRunsByPriorityThenPushOrder() {
        List<String> ran = new ArrayList<>();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().build(), task -> {
                ran.add(task.identifier());
                return Decision.success();
            })
            .build();

        varde.push(TaskDraft.of(JOBS, "a", null));
        varde.push(TaskDraft.builder(JOBS, "b").priority(5).build());
        varde.push(TaskDraft.of(JOBS, "c", null));
        varde.push(TaskDraft.builder(JOBS, "later").delay(Duration.ofMinutes(1)).build());

        assertThat(varde.runReady()).isEqualTo(3);
        assertThat(ran).containsExactly("b", "a", "c");
        assertThat(varde.task(JOBS, "later").state()).isEqualTo("scheduled");

        varde.drain();
        assertThat(ran).containsExactly("b", "a", "c", "later");
        assertThat(varde.now()).isEqualTo(START.plus(Duration.ofMinutes(1)));
    }

    @Test
    void claimTakesAtMostBatchSizeAndConcurrency() {
        List<Integer> batches = new ArrayList<>();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().batchSize(3).concurrency(2).build(), _ -> Decision.success())
            .topicBatch(NEXT, options().batchSize(3).concurrency(1).build(), batch -> {
                batches.add(batch.size());
                return Map.of();
            })
            .build();
        for (int i = 0; i < 5; i++) {
            varde.push(TaskDraft.of(JOBS, "j" + i, null));
            varde.push(TaskDraft.of(NEXT, "n" + i, null));
        }

        assertThat(varde.runNext(JOBS)).isEqualTo(2);
        assertThat(varde.runNext(NEXT)).isEqualTo(3);
        varde.drain();
        assertThat(batches).containsExactly(3, 2);
        assertThat(varde.admin().stats(JOBS)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
    }

    @Test
    void singularRunsOneTaskPerIdentifierAndHoldsTheLaneBehindARetry() {
        List<String> ran = new ArrayList<>();
        AtomicInteger x1Runs = new AtomicInteger();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().ordering(Ordering.SINGULAR).build(), task -> {
                ran.add(task.identifier() + ":" + task.payload());
                if ("1".equals(task.payload()) && task.identifier().equals("x") && x1Runs.getAndIncrement() == 0) {
                    return Decision.retryAfter(Duration.ofSeconds(30), new IllegalStateException("busy"));
                }
                return Decision.success();
            })
            .build();

        varde.push(TaskDraft.of(JOBS, "x", "1"));
        varde.push(TaskDraft.of(JOBS, "x", "2"));
        varde.push(TaskDraft.of(JOBS, "y", "1"));

        varde.runReady();
        // x:2 waits behind x:1, which is backing off
        assertThat(ran).containsExactly("x:1", "y:1");

        varde.drain();
        assertThat(ran).containsExactly("x:1", "y:1", "x:1", "x:2");
        assertThat(varde.now()).isEqualTo(START.plusSeconds(30));
        assertThat(varde.admin().searchByIdentifier("x", 10)).extracting(VardeAdmin.TaskSummary::state,
                VardeAdmin.TaskSummary::failures)
            .containsExactly(tuple("succeeded", 0), tuple("succeeded", 1));
    }

    @Test
    void aDeadLetterBlocksItsLaneWhenAsked() {
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().ordering(Ordering.SINGULAR).blockLaneOnDeadLetter(true)
                .retryPolicy(RetryPolicy.none()).build(), task -> {
                    if ("poison".equals(task.payload())) {
                        throw new IllegalArgumentException("cannot parse");
                    }
                    return Decision.success();
                })
            .build();

        varde.push(TaskDraft.of(JOBS, "x", "poison"));
        varde.push(TaskDraft.of(JOBS, "x", "fine"));
        varde.push(TaskDraft.of(JOBS, "y", "fine"));
        varde.drain();

        // task() and the assertions look at the newest task for an identifier: here the one held behind the dead letter
        assertThat(varde.task(JOBS, "x").state()).isEqualTo("ready");
        varde.assertSucceeded(JOBS, "y");
        assertThat(varde.admin().stats(JOBS)).isEqualTo(new VardeAdmin.TopicStats(1, 0, 0, 1));

        List<VardeAdmin.DeadLetterTask> dead = varde.admin().deadLetters(JOBS, 10);
        assertThat(dead).singleElement().satisfies(d -> {
            assertThat(d.failures()).isEqualTo(1);
            assertThat(d.lastError()).isEqualTo("java.lang.IllegalArgumentException: cannot parse");
            assertThat(d.contentType()).isEqualTo("text");
            assertThat(new String(d.payload())).isEqualTo("poison");
        });
        assertThat(varde.admin().discardDeadLetters(dead.getFirst().taskId())).isEqualTo(1);

        varde.drain();
        assertThat(varde.admin().searchByIdentifier("x", 10)).extracting(VardeAdmin.TaskSummary::state)
            .containsExactly("succeeded", "discarded");
    }

    @Test
    void coalesceMergesIntoTheWaitingTaskAndDedupReturnsTheQueuedOne() {
        List<String> ran = new ArrayList<>();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().build(), task -> {
                ran.add(task.identifier() + "=" + task.payload() + "@" + task.headers());
                return Decision.success();
            })
            .build();

        PushResult first = varde.push(TaskDraft.builder(JOBS, "k").payload("v1").coalesce()
            .delay(Duration.ofMinutes(10)).header("h", "1").build());
        List<PushResult> more = varde.pushAll(List.of(
            TaskDraft.builder(JOBS, "k").payload("v2").coalesce().priority(3).build(),
            TaskDraft.builder(JOBS, "k").payload("v3").coalesce().delay(Duration.ofMinutes(5)).header("h", "3").build()));
        PushResult d1 = varde.push(TaskDraft.builder(JOBS, "d").payload("first").dedupKey("once").build());
        PushResult d2 = varde.push(TaskDraft.builder(JOBS, "d").payload("second").dedupKey("once").build());

        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(more).extracting(PushResult::status, PushResult::taskId).containsOnly(
            tuple(PushResult.Status.COALESCED, first.taskId()));
        assertThat(d2).isEqualTo(new PushResult(d1.taskId(), PushResult.Status.DEDUPLICATED));
        // the earliest run time (now, from v2) and the newest payload and headers win
        assertThat(varde.task(JOBS, "k").state()).isEqualTo("ready");

        varde.runReady();
        assertThat(ran).containsExactly("k=v3@{h=3}", "d=first@{}");

        // a claimed task no longer absorbs pushes, and a finished one frees its dedup key
        assertThat(varde.push(TaskDraft.builder(JOBS, "k").payload("v4").coalesce().build()).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(varde.push(TaskDraft.builder(JOBS, "d").payload("third").dedupKey("once").build()).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(varde.pushedIdentifiers(JOBS)).containsExactly("k", "k", "k", "d", "d", "k", "d");
    }

    @Test
    void retriesBackOffExponentiallyAndDeadLetterAfterTheLastAttempt() {
        AtomicReference<InMemoryVarde> self = new AtomicReference<>();
        List<Instant> attempts = new ArrayList<>();
        AtomicInteger uncounted = new AtomicInteger();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(3))
                .attempts(4)).build(), _ -> {
                    attempts.add(self.get().now());
                    throw new UnsupportedOperationException("down");
                })
            .topic(NEXT, options().retryPolicy(RetryPolicy.standard().notCounting(IllegalStateException.class)).build(),
                _ -> uncounted.incrementAndGet() <= 2
                    ? Decision.retry(new IllegalStateException("not counted"))
                    : Decision.success())
            .build();
        self.set(varde);

        varde.push(TaskDraft.of(JOBS, "t", null));
        varde.drain(JOBS);

        // 1 s, 2 s, then capped at 3 s; the fourth counted failure is the last attempt
        assertThat(attempts).containsExactly(START, START.plusSeconds(1), START.plusSeconds(3), START.plusSeconds(6));
        VardeAdmin.TaskSummary dead = varde.assertDeadLettered(JOBS, "t",
            e -> e.equals("java.lang.UnsupportedOperationException: down"));
        assertThat(dead.failures()).isEqualTo(4);
        assertThat(dead.claims()).isEqualTo(4);

        varde.push(TaskDraft.of(NEXT, "n", null));
        varde.drain(NEXT);
        VardeAdmin.TaskSummary n = varde.assertSucceeded(NEXT, "n");
        assertThat(n.failures()).isZero();
        assertThat(n.claims()).isEqualTo(3);
    }

    @Test
    void ttlExpiresTasksThatDidNotRunInTime() {
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().build(), _ -> Decision.success())
            .build();

        varde.push(TaskDraft.builder(JOBS, "stale").delay(Duration.ofMinutes(2)).ttl(Duration.ofMinutes(1)).build());
        varde.push(TaskDraft.builder(JOBS, "fresh").delay(Duration.ofMinutes(2)).ttl(Duration.ofMinutes(5)).build());
        varde.drain();

        varde.assertExpired(JOBS, "stale");
        varde.assertSucceeded(JOBS, "fresh");
        assertThat(varde.admin().recentOutcomes(JOBS, 10)).extracting(VardeAdmin.CompletedTask::identifier,
                VardeAdmin.CompletedTask::outcome)
            .containsExactly(tuple("fresh", VardeAdmin.Outcome.SUCCEEDED), tuple("stale", VardeAdmin.Outcome.EXPIRED));

        varde.push(TaskDraft.builder(JOBS, "x").ttl(Duration.ofSeconds(10)).delay(Duration.ofSeconds(20)).build());
        varde.advanceClock(Duration.ofSeconds(10));
        varde.assertExpired(JOBS, "x");
    }

    @Test
    void cancelPendingCancelsOnlyUnclaimedTasks() {
        AtomicInteger runs = new AtomicInteger();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().build(), _ -> runs.incrementAndGet() == 1
                ? Decision.later(Duration.ofMinutes(1)) : Decision.success())
            .build();

        varde.push(TaskDraft.of(JOBS, "a", "claimed"));
        varde.runReady();
        varde.push(TaskDraft.of(JOBS, "a", "pending"));
        varde.push(TaskDraft.builder(JOBS, "a").payload("delayed").delay(Duration.ofHours(1)).build());

        assertThat(varde.cancelPending(JOBS, "a")).isEqualTo(2);
        varde.drain();
        assertThat(varde.admin().searchByIdentifier("a", 10)).extracting(VardeAdmin.TaskSummary::state)
            .containsExactly("cancelled", "cancelled", "succeeded");
    }

    @Test
    void childPushesLandOnlyWhenTheParentSucceedsAndCarryTheLineage() {
        AtomicInteger attempts = new AtomicInteger();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1))
                .attempts(3)).build(), task -> {
                    task.push(NEXT, task.identifier() + "-child", "attempt " + attempts.incrementAndGet());
                    task.onCommit(_ -> { });
                    return attempts.get() == 1 ? Decision.retry(new RuntimeException("first try")) : Decision.success();
                })
            .topic(NEXT, options().build(), task -> {
                task.pushAll(List.of(TaskDraft.of(LEAF, "leaf", task.payload())));
                return Decision.success();
            })
            .producerTopic(LEAF)
            .build();

        long root = varde.push(TaskDraft.of(JOBS, "p", null)).taskId();
        varde.drain();

        assertThat(varde.pushedPayloads(NEXT)).containsExactly("attempt 2");
        assertThat(varde.skippedCommitHooks()).isEqualTo(1);
        assertThat(varde.lineage(root)).extracting(VardeAdmin.TaskSummary::topic, VardeAdmin.TaskSummary::identifier,
                VardeAdmin.TaskSummary::state)
            .containsExactly(
                tuple("mem-jobs", "p", "succeeded"),
                tuple("mem-next", "p-child", "succeeded"),
                tuple("mem-leaf", "leaf", "ready"));
        List<VardeAdmin.TaskSummary> tree = varde.lineage(root);
        assertThat(tree.get(1).parentId()).isEqualTo(root);
        assertThat(tree.get(2).parentId()).isEqualTo(tree.get(1).taskId());
        assertThat(tree.get(2).rootId()).isEqualTo(root);
    }

    @Test
    void batchHandlersDefaultMissingDecisionsToSuccessAndFailTogether() {
        AtomicInteger calls = new AtomicInteger();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topicBatch(JOBS, options().retryPolicy(RetryPolicy.none()).build(), batch -> {
                if (calls.incrementAndGet() == 2) {
                    throw new IllegalStateException("db down");
                }
                Map<Long, Decision> decisions = new LinkedHashMap<>();
                for (Task<String> t : batch) {
                    if ("skip".equals(t.payload())) {
                        decisions.put(t.id(), Decision.filtered("not today"));
                    }
                }
                return decisions;
            })
            .build();

        varde.pushAll(List.of(TaskDraft.of(JOBS, "a", "go"), TaskDraft.of(JOBS, "b", "skip")));
        varde.drain();
        varde.assertSucceeded(JOBS, "a");
        varde.assertFiltered(JOBS, "b", "not today");

        varde.pushAll(List.of(TaskDraft.of(JOBS, "c", "go"), TaskDraft.of(JOBS, "d", "go")));
        varde.drain();
        varde.assertDeadLettered(JOBS, "c", e -> e.contains("db down"));
        varde.assertDeadLettered(JOBS, "d", e -> e.contains("db down"));
        assertThatThrownBy(varde::assertNoDeadLetters).isInstanceOf(AssertionError.class)
            .hasMessageContaining("mem-jobs/c (java.lang.IllegalStateException: db down)");
    }

    @Test
    void adminRevivesRunsNowCancelsAndPauses() {
        List<String> ran = new ArrayList<>();
        InMemoryVarde varde = InMemoryVarde.builder()
            .topic(JOBS, options().retryPolicy(RetryPolicy.none()).build(), task -> {
                ran.add(task.identifier());
                if (task.failures() == 0 && "fail-once".equals(task.payload()) && !ran.contains("revived")) {
                    ran.add("revived");
                    throw new IllegalStateException("x");
                }
                return Decision.success();
            })
            .build();

        long delayed = varde.push(TaskDraft.builder(JOBS, "delayed").delay(Duration.ofDays(1)).build()).taskId();
        long doomed = varde.push(TaskDraft.builder(JOBS, "doomed").delay(Duration.ofDays(1)).build()).taskId();
        varde.push(TaskDraft.of(JOBS, "f", "fail-once"));

        assertThat(varde.admin().pause(JOBS)).isTrue();
        assertThat(varde.runReady()).isZero();
        assertThat(varde.admin().topics()).singleElement().satisfies(t -> {
            assertThat(t.paused()).isTrue();
            assertThat(t.processingLocally()).isTrue();
        });
        assertThat(varde.admin().resume(JOBS)).isTrue();

        varde.runReady();
        long deadId = varde.assertDeadLettered(JOBS, "f").taskId();
        assertThat(varde.admin().reviveDeadLetters(deadId)).isEqualTo(1);
        assertThat(varde.admin().runNow(delayed)).isEqualTo(1);
        assertThat(varde.admin().cancel(doomed)).isEqualTo(1);
        varde.runReady();

        // a revived task runs at priority 1, ahead of the default 0
        assertThat(ran).containsExactly("f", "revived", "f", "delayed");
        varde.assertSucceeded(JOBS, "f");
        varde.assertCancelled(JOBS, "doomed");
        assertThat(varde.now()).isEqualTo(START);
    }

    @Test
    void drainFailsOnARunawayLoop() {
        InMemoryVarde varde = InMemoryVarde.builder()
            .maxExecutions(50)
            .topic(JOBS, options().build(), _ -> Decision.later(Duration.ofSeconds(1)))
            .build();
        varde.push(TaskDraft.of(JOBS, "forever", null));

        assertThatThrownBy(varde::drain).isInstanceOf(AssertionError.class).hasMessageContaining("without settling");
    }

    @Test
    void whatItDoesNotModelSaysSo() {
        InMemoryVarde varde = InMemoryVarde.builder().producerTopic(JOBS).build();
        BatchDraft batch = BatchDraft.builder().add(TaskDraft.of(JOBS, "a", null)).build();

        assertThatThrownBy(() -> varde.pushBatch(batch)).isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("VardeExtension");
        assertThatThrownBy(() -> varde.admin().nodes()).isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("admin().nodes");
        assertThatThrownBy(() -> varde.drain(JOBS)).isInstanceOf(IllegalArgumentException.class);

        varde.on((Connection) java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
            new Class<?>[] {Connection.class}, (_, _, _) -> null)).push(TaskDraft.of(JOBS, "via-tx", null));
        assertThat(varde.task(JOBS, "via-tx").state()).isEqualTo("ready");
        assertThat(varde.isRunning()).isTrue();
        varde.close();
        assertThat(varde.isRunning()).isFalse();
    }
}
