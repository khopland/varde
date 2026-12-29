package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Trailing-edge debounce and bounded coalescing via {@link TaskDraft.Builder#debounce(Duration, Duration)}. */
class DebounceTest {

    private static final Duration QUIET = Duration.ofSeconds(10);
    private static final Duration MAX_WAIT = Duration.ofSeconds(30);

    static final TopicRef<String> REINDEX = TopicRef.of("deb-reindex", String.class);
    static final TopicRef<String> SINGULAR = TopicRef.of("deb-singular", String.class);
    static final SignalRef<String> READY_SIGNAL = SignalRef.of(REINDEX, "ready", String.class);

    private record Observed(long taskId, String identifier, String payload, Map<String, String> headers, String signal) {}

    private final List<Observed> observed = new CopyOnWriteArrayList<>();
    private final List<String> singularObserved = new CopyOnWriteArrayList<>();
    private final AtomicReference<CountDownLatch> enteredHandler = new AtomicReference<>();
    private final AtomicReference<CountDownLatch> releaseHandler = new AtomicReference<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .defaultTopicOptions(o -> o
            .replaceable(true)
            .concurrency(2)
            .retryPolicy(RetryPolicy.none())
            .pollInterval(Duration.ofMillis(20)))
        .topic(REINDEX, task -> {
            CountDownLatch entered = enteredHandler.get();
            CountDownLatch release = releaseHandler.get();
            if (entered != null && release != null) {
                entered.countDown();
                try {
                    if (!release.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("timed out waiting for release");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            String signalValue = switch (task.signal(READY_SIGNAL)) {
                case Signal.Received<String>(var value) -> value != null ? value : "";
                case Signal.NotYet<String> _, Signal.TimedOut<String> _ -> "";
            };
            observed.add(new Observed(
                task.id(),
                task.identifier(),
                task.payload() != null ? task.payload() : "",
                task.headers(),
                signalValue));
            return Decision.success();
        })
        .topic(SINGULAR, o -> o.ordering(Ordering.SINGULAR), task -> {
            CountDownLatch entered = enteredHandler.get();
            CountDownLatch release = releaseHandler.get();
            if (entered != null && release != null) {
                entered.countDown();
                try {
                    if (!release.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("timed out waiting for release");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            singularObserved.add(task.identifier() + ":" + task.payload());
            return Decision.success();
        }));

    @Test
    void rapidBurstCollapsesIntoOneTaskRunningAfterQuietPeriod() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(REINDEX, "doc-1", "v1").debounce(QUIET, MAX_WAIT).push();
        assertThat(first).isNotNull();
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

        // Push again at t=5s and t=10s: each slides run_at forward by 10s
        tester.advanceClock(Duration.ofSeconds(5));
        assertThat(tester.step(REINDEX)).isZero();
        PushResult second = varde.draft(REINDEX, "doc-1", "v2").debounce(QUIET, MAX_WAIT).push();
        assertThat(second).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        tester.advanceClock(Duration.ofSeconds(5)); // t=10s (would have fired for v1, must NOT fire now)
        assertThat(tester.step(REINDEX)).isZero();
        PushResult third = varde.draft(REINDEX, "doc-1", "v3").debounce(QUIET, MAX_WAIT).push();
        assertThat(third).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        // 9s after last push (t=19s): still quiet period not elapsed
        tester.advanceClock(Duration.ofSeconds(9));
        assertThat(tester.step(REINDEX)).isZero();
        assertThat(observed).isEmpty();

        // 10s after last push (t=20s): fires once with latest payload
        tester.advanceClock(Duration.ofSeconds(1));
        assertThat(tester.step(REINDEX)).isEqualTo(1);
        assertThat(observed).singleElement().satisfies(o -> {
            assertThat(o.taskId()).isEqualTo(first.taskId());
            assertThat(o.identifier()).isEqualTo("doc-1");
            assertThat(o.payload()).isEqualTo("v3");
        });
    }

    @Test
    void continuousStreamHitsMaxWaitCeilingAndFiresOnTime() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(REINDEX, "hot-key", "v0").debounce(QUIET, MAX_WAIT).push();
        assertThat(first).isNotNull();
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

        // Keep pushing every 6 seconds: at t=6, 12, 18, 24 -> run_at slides to 16, 22, 28, capped at 30!
        for (int i = 1; i <= 4; i++) {
            tester.advanceClock(Duration.ofSeconds(6));
            assertThat(tester.step(REINDEX)).isZero();
            PushResult next = varde.draft(REINDEX, "hot-key", "v" + i).debounce(QUIET, MAX_WAIT).push();
            assertThat(next).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));
        }

        // t=29s: 1 second before maxWait ceiling, still scheduled
        tester.advanceClock(Duration.ofSeconds(5));
        assertThat(tester.step(REINDEX)).isZero();
        PushResult at29 = varde.draft(REINDEX, "hot-key", "v5").debounce(QUIET, MAX_WAIT).push();
        assertThat(at29).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));
        assertThat(tester.step(REINDEX)).isZero();

        // t=30s: maxWait reached! Even with another push at t=30s, task becomes ready immediately (stage=0)
        tester.advanceClock(Duration.ofSeconds(1));
        PushResult at30 = varde.draft(REINDEX, "hot-key", "v6").debounce(QUIET, MAX_WAIT).push();
        assertThat(at30).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        assertThat(varde.admin().topic(REINDEX).stats().ready()).isEqualTo(1);
        assertThat(tester.step(REINDEX)).isEqualTo(1);
        assertThat(observed).singleElement().satisfies(o -> {
            assertThat(o.taskId()).isEqualTo(first.taskId());
            assertThat(o.payload()).isEqualTo("v6");
        });
    }

    @Test
    void pushPastMaxWaitWhileUnclaimedMakesTaskImmediatelyReady() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(REINDEX, "overdue", "v1").debounce(QUIET, MAX_WAIT).push();
        assertThat(first).isNotNull();

        // Clock jumps well past maxWait while workers are held (unclaimed)
        tester.advanceClock(Duration.ofSeconds(45));
        PushResult late = varde.draft(REINDEX, "overdue", "v2").debounce(QUIET, MAX_WAIT).push();
        assertThat(late).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        // Must be stage=0 (READY), not re-delayed into stage=2
        assertThat(varde.admin().topic(REINDEX).stats().ready()).isEqualTo(1);
        assertThat(varde.admin().topic(REINDEX).stats().scheduled()).isZero();
        assertThat(tester.step(REINDEX)).isEqualTo(1);
        assertThat(observed).singleElement().extracting(Observed::payload).isEqualTo("v2");
    }

    @Test
    void preservesLatestPayloadHeadersHighestPriorityAndSignals() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(REINDEX, "sig-doc", "v1")
            .priority(5)
            .header("rev", "1")
            .header("old-only", "gone")
            .debounce(QUIET, MAX_WAIT)
            .push();
        assertThat(first).isNotNull();

        // Deliver a signal to the waiting debounced task
        assertThat(varde.signal(READY_SIGNAL, "sig-doc", "sig-payload")).isEqualTo(1);

        // Coalescing debounce push with lower priority, new headers, new payload
        tester.advanceClock(Duration.ofSeconds(4));
        PushResult second = varde.draft(REINDEX, "sig-doc", "v2")
            .priority(1)
            .header("rev", "2")
            .debounce(QUIET, MAX_WAIT)
            .push();
        assertThat(second).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        // Priority kept the maximum (5)
        VardeAdmin.QueuedTask queued = varde.admin().topic(REINDEX).queuedTasks(null, 0, 10).stream()
            .filter(q -> q.taskId() == first.taskId()).findFirst().orElseThrow();
        assertThat(queued.priority()).isEqualTo(5);

        tester.advanceClock(QUIET);
        assertThat(tester.step(REINDEX)).isEqualTo(1);
        assertThat(observed).singleElement().satisfies(o -> {
            assertThat(o.taskId()).isEqualTo(first.taskId());
            assertThat(o.payload()).isEqualTo("v2");
            assertThat(o.headers()).containsOnly(Map.entry("rev", "2"));
            assertThat(o.signal()).isEqualTo("sig-payload");
        });
    }

    @Test
    void debounceWhileEarlierTaskIsRunningQueuesCleanDirtyFlagFollowUp() throws Exception {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(SINGULAR, "entity-1", "v1").debounce(QUIET, MAX_WAIT).push();
        assertThat(first).isNotNull();
        tester.advanceClock(QUIET);

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        enteredHandler.set(entered);
        releaseHandler.set(release);

        // Start running the first task and pause inside handler
        CompletableFuture<Integer> firstStep = CompletableFuture.supplyAsync(() -> tester.step(SINGULAR));
        try {
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

            // While v1 is running, two new mutations arrive for entity-1
            PushResult second = varde.draft(SINGULAR, "entity-1", "v2").debounce(QUIET, MAX_WAIT).push();
            assertThat(second).isNotNull();
            assertThat(second.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(second.taskId()).isNotEqualTo(first.taskId());

            PushResult third = varde.draft(SINGULAR, "entity-1", "v3").debounce(QUIET, MAX_WAIT).push();
            assertThat(third).isEqualTo(new PushResult(second.taskId(), PushResult.Status.COALESCED));
        } finally {
            enteredHandler.set(null);
            releaseHandler.set(null);
            release.countDown();
        }
        assertThat(firstStep.get(15, TimeUnit.SECONDS)).isEqualTo(1);
        assertThat(singularObserved).containsExactly("entity-1:v1");

        // Follow-up debounced task is still scheduled for quietPeriod
        assertThat(tester.step(SINGULAR)).isZero();
        tester.advanceClock(QUIET);
        assertThat(tester.step(SINGULAR)).isEqualTo(1);
        assertThat(singularObserved).containsExactly("entity-1:v1", "entity-1:v3");
    }

    @Test
    void pushAllCollapsesDuplicateIdentifiersWithinOneBatchAndAgainstQueued() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // Batch with duplicates for k1 and a separate k2
        List<PushResult> batch1 = varde.pushAll(List.of(
            TaskDraft.builder(REINDEX, "k1").payload("a1").priority(5).header("h", "1").debounce(QUIET, MAX_WAIT).build(),
            TaskDraft.builder(REINDEX, "k2").payload("b1").debounce(QUIET, MAX_WAIT).build(),
            TaskDraft.builder(REINDEX, "k1").payload("a2").priority(1).header("h", "2").debounce(QUIET, MAX_WAIT).build(),
            TaskDraft.builder(REINDEX, "k1").payload("a3").priority(3).header("h", "3").debounce(Duration.ofSeconds(15), MAX_WAIT).build()
        ));
        assertThat(batch1).extracting(PushResult::status).containsExactly(
            PushResult.Status.ENQUEUED,
            PushResult.Status.ENQUEUED,
            PushResult.Status.COALESCED,
            PushResult.Status.COALESCED);
        assertThat(batch1.get(2).taskId()).isEqualTo(batch1.get(0).taskId());
        assertThat(batch1.get(3).taskId()).isEqualTo(batch1.get(0).taskId());
        assertThat(batch1.get(1).taskId()).isNotEqualTo(batch1.get(0).taskId());

        // k1 took the longer quietPeriod (15s) and highest priority (5); k2 has 10s
        VardeAdmin.QueuedTask k1Queued = varde.admin().topic(REINDEX).queuedTasks(null, 0, 10).stream()
            .filter(q -> q.taskId() == batch1.get(0).taskId()).findFirst().orElseThrow();
        assertThat(k1Queued.priority()).isEqualTo(5);

        // Second pushAll against already-waiting k1 -> all results for k1 report COALESCED
        tester.advanceClock(Duration.ofSeconds(5));
        List<PushResult> batch2 = varde.pushAll(List.of(
            TaskDraft.builder(REINDEX, "k1").payload("a4").header("h", "4").debounce(QUIET, MAX_WAIT).build(),
            TaskDraft.builder(REINDEX, "k1").payload("a5").header("h", "5").debounce(QUIET, MAX_WAIT).build()
        ));
        assertThat(batch2).containsExactly(
            new PushResult(batch1.get(0).taskId(), PushResult.Status.COALESCED),
            new PushResult(batch1.get(0).taskId(), PushResult.Status.COALESCED));

        // At t=10s: k2 runs, k1 still waits until t=15s
        tester.advanceClock(Duration.ofSeconds(5));
        tester.drainOnly(REINDEX);
        assertThat(observed).extracting(o -> o.identifier() + ":" + o.payload())
            .containsExactly("k2:b1", "k1:a5");
        assertThat(observed.get(1).headers()).containsOnly(Map.entry("h", "5"));
    }

    @Test
    void rolledBackDebouncedPushDoesNotSlideRunAtOrOverwritePayload() throws Exception {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // 1. Rollback of initial push leaves nothing queued
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            PushResult res = varde.on(conn).draft(REINDEX, "rb-init", "ghost").debounce(QUIET, MAX_WAIT).push();
            assertThat(res.status()).isEqualTo(PushResult.Status.ENQUEUED);
            conn.rollback();
        }
        assertThat(varde.admin().topic(REINDEX).stats().scheduled()).isZero();

        // 2. Rollback of coalescing debounce push leaves original run_at, payload, headers, and priority intact
        PushResult committed = varde.draft(REINDEX, "rb-key", "original")
            .priority(2)
            .header("k", "orig")
            .debounce(QUIET, MAX_WAIT)
            .push();
        assertThat(committed).isNotNull();

        tester.advanceClock(Duration.ofSeconds(5));
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            PushResult rolledBack = varde.on(conn).draft(REINDEX, "rb-key", "rolled-back")
                .priority(9)
                .header("k", "bad")
                .debounce(QUIET, MAX_WAIT)
                .push();
            assertThat(rolledBack).isEqualTo(new PushResult(committed.taskId(), PushResult.Status.COALESCED));
            conn.rollback();
        }

        // Original task fires at t=10s (NOT slid to t=15s) with original payload and headers
        tester.advanceClock(Duration.ofSeconds(5));
        assertThat(tester.step(REINDEX)).isEqualTo(1);
        assertThat(observed).singleElement().satisfies(o -> {
            assertThat(o.taskId()).isEqualTo(committed.taskId());
            assertThat(o.payload()).isEqualTo("original");
            assertThat(o.headers()).containsOnly(Map.entry("k", "orig"));
        });
    }

    @Test
    void quietPeriodEqualsMaxWaitActsAsFixedWindowAndDraftCopyPreservesDebounce() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        Duration window = Duration.ofSeconds(10);
        TaskDraft<String> draft = TaskDraft.builder(REINDEX, "fixed-win")
            .payload("v1")
            .debounce(window, window)
            .build();
        assertThat(draft.insertion()).isEqualTo(Insertion.COALESCE);
        assertThat(draft.debounceQuietPeriod()).isEqualTo(window);
        assertThat(draft.debounceMaxWait()).isEqualTo(window);
        assertThat(draft.toBuilder().build()).isEqualTo(draft).hasSameHashCodeAs(draft);
        assertThat(draft.toString()).contains("debounce=");

        PushResult first = varde.push(draft);
        tester.advanceClock(Duration.ofSeconds(8));
        PushResult second = varde.push(draft.toBuilder().payload("v2").build());
        assertThat(second).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        // Even though v2 arrived at t=8s, maxWait == 10s so it fires right at t=10s
        tester.advanceClock(Duration.ofSeconds(2));
        assertThat(tester.step(REINDEX)).isEqualTo(1);
        assertThat(observed).singleElement().extracting(Observed::payload).isEqualTo("v2");
    }
}
