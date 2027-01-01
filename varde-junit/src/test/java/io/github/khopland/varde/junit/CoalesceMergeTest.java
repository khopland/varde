package io.github.khopland.varde.junit;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BinaryOperator;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** End-to-end tests for opt-in custom payload merging on {@code coalesce}. */
class CoalesceMergeTest {

    static final TopicRef<Counter> COUNTERS = TopicRef.of("cm-counters", Counter.class);
    static final TopicRef<String> STRINGS = TopicRef.of("cm-strings", String.class);
    static final TopicRef<Counter> SINGULAR = TopicRef.of("cm-singular", Counter.class);
    static final TopicRef<String> DRIVER = TopicRef.of("cm-driver", String.class);
    static final TopicRef<Versioned> VERSIONED = TopicRef.of("cm-versioned", Versioned.class);
    static final SignalRef<String> READY_SIGNAL = SignalRef.of(STRINGS, "ready", String.class);

    record Counter(int total, List<String> tags) {
        static Counter of(int n, String... tags) {
            return new Counter(n, List.of(tags));
        }

        static @Nullable Counter sum(@Nullable Counter existing, @Nullable Counter incoming) {
            if (existing == null) {
                return incoming;
            }
            if (incoming == null) {
                return existing;
            }
            Set<String> merged = new LinkedHashSet<>(existing.tags());
            merged.addAll(incoming.tags());
            return new Counter(existing.total() + incoming.total(), List.copyOf(merged));
        }
    }

    record Versioned(String value) {}

    private record ObservedString(
        long taskId,
        String identifier,
        @Nullable String payload,
        Map<String, String> headers,
        String signal,
        @Nullable Long parentId,
        @Nullable Long rootId
    ) {}

    private final List<Counter> counterObserved = new CopyOnWriteArrayList<>();
    private final List<ObservedString> stringObserved = new CopyOnWriteArrayList<>();
    private final List<Counter> singularObserved = new CopyOnWriteArrayList<>();
    private final List<Versioned> versionedObserved = new CopyOnWriteArrayList<>();
    private final List<TaskEvent.Pushed> pushEvents = new CopyOnWriteArrayList<>();
    private final List<String> decodedContentTypes = new CopyOnWriteArrayList<>();

    private final AtomicReference<@Nullable CountDownLatch> singularEntered = new AtomicReference<>();
    private final AtomicReference<@Nullable CountDownLatch> singularRelease = new AtomicReference<>();
    private final AtomicReference<@Nullable Varde> vardeRef = new AtomicReference<>();
    private final AtomicReference<@Nullable String> interceptorPrefix = new AtomicReference<>();

    private final PayloadCodec<Counter> counterCodec = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "counter";
        }

        @Override
        public byte[] encode(Counter payload) {
            String tags = String.join(",", payload.tags());
            return (payload.total() + ";" + tags).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public @Nullable Counter decode(byte[] bytes) {
            String text = new String(bytes, StandardCharsets.UTF_8);
            int sep = text.indexOf(';');
            int total = Integer.parseInt(text.substring(0, sep));
            String rest = text.substring(sep + 1);
            List<String> tags = rest.isEmpty() ? List.of() : List.of(rest.split(","));
            return new Counter(total, tags);
        }
    };

    private final PayloadCodec<Versioned> versionedCodec = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "v2";
        }

        @Override
        public byte[] encode(Versioned payload) {
            return payload.value().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public @Nullable Versioned decode(byte[] bytes) {
            return new Versioned(new String(bytes, StandardCharsets.UTF_8));
        }

        @Override
        public @Nullable Versioned decode(byte[] bytes, String contentType) {
            decodedContentTypes.add(contentType);
            return new Versioned(contentType + ":" + new String(bytes, StandardCharsets.UTF_8));
        }
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .defaultTopicOptions(o -> o
            .replaceable(true)
            .concurrency(4)
            .retryPolicy(RetryPolicy.none())
            .pollInterval(Duration.ofMillis(20)))
        .codecs(type -> type.equals(TypeRef.of(Counter.class)) ? counterCodec
            : type.equals(TypeRef.of(Versioned.class)) ? versionedCodec : null)
        .observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Pushed p) {
                    pushEvents.add(p);
                }
            }
        })
        .extension(new TopicExtension() {
            @Override
            public String name() {
                return "prefix-interceptor";
            }

            @Override
            public @Nullable PushInterceptor pushInterceptor(String topicName, @Nullable TopicOptions options) {
                if (!STRINGS.name().equals(topicName)) {
                    return null;
                }
                return (draft, _) -> {
                    String prefix = interceptorPrefix.get();
                    if (prefix == null || !(draft.payload() instanceof String s)) {
                        return draft;
                    }
                    @SuppressWarnings("unchecked")
                    TaskDraft<String> typed = (TaskDraft<String>) draft;
                    return typed.toBuilder().payload(prefix + s).build();
                };
            }
        })
        .topic(COUNTERS, task -> {
            Counter payload = task.payload();
            if (payload != null) {
                counterObserved.add(payload);
            }
            return Decision.success();
        })
        .topic(STRINGS, task -> {
            String signalValue = switch (task.signal(READY_SIGNAL)) {
                case Signal.Received<String>(var value) -> value != null ? value : "";
                case Signal.NotYet<String> _, Signal.TimedOut<String> _ -> "";
            };
            stringObserved.add(new ObservedString(
                task.id(), task.identifier(), task.payload(), task.headers(), signalValue, task.parentId(), task.rootId()));
            return Decision.success();
        })
        .topic(SINGULAR, o -> o.ordering(Ordering.SINGULAR), task -> {
            CountDownLatch entered = singularEntered.get();
            CountDownLatch release = singularRelease.get();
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
            Counter payload = task.payload();
            if (payload != null) {
                singularObserved.add(payload);
            }
            return Decision.success();
        })
        .topic(DRIVER, o -> o.concurrency(1).batchSize(1), task -> {
            Varde v = vardeRef.get();
            assertThat(v).isNotNull();
            if ("fail".equals(task.identifier())) {
                assertThat(v.coalesce(STRINGS, "staged-key", "bad", (a, next) -> a + "+" + next)).isNull();
                return Decision.deadLetter(new IllegalStateException("abort"));
            }
            assertThat(v.coalesce(STRINGS, "staged-key", task.payload(),
                (a, next) -> (a != null ? a : "") + "+" + (next != null ? next : ""))).isNull();
            return Decision.success();
        })
        .topic(VERSIONED, task -> {
            Versioned payload = task.payload();
            if (payload != null) {
                versionedObserved.add(payload);
            }
            return Decision.success();
        }));

    @Test
    void freshInsertDoesNotInvokeMergerAndSubsequentPushesAccumulate() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        AtomicInteger mergeCalls = new AtomicInteger();

        BinaryOperator<@Nullable Counter> countingSum = (existing, incoming) -> {
            mergeCalls.incrementAndGet();
            return Counter.sum(existing, incoming);
        };

        PushResult first = varde.coalesce(COUNTERS, "acct-1", Counter.of(10, "a"), countingSum);
        assertThat(first).isNotNull();
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(mergeCalls).hasValue(0);

        // Second via Topic<T> handle
        Topic<Counter> topic = varde.topic(COUNTERS);
        PushResult second = topic.coalesce("acct-1", Counter.of(25, "b", "a"), countingSum);
        assertThat(second).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));
        assertThat(mergeCalls).hasValue(1);

        // Third via draft builder
        PushResult third = varde.draft(COUNTERS, "acct-1", Counter.of(5, "c")).coalesce(countingSum);
        assertThat(third).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));
        assertThat(mergeCalls).hasValue(2);

        assertThat(tester.step(COUNTERS)).isEqualTo(1);
        assertThat(counterObserved).containsExactly(new Counter(40, List.of("a", "b", "c")));
    }

    @Test
    void singularRunningTaskGetsFreshCoalescedFollowUpBehindIt() throws Exception {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.coalesce(SINGULAR, "entity-1", Counter.of(1, "run1"), Counter::sum);
        assertThat(first).isNotNull();
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        singularEntered.set(entered);
        singularRelease.set(release);

        CompletableFuture<Integer> firstRun = CompletableFuture.supplyAsync(() -> tester.step(SINGULAR));
        PushResult second;
        PushResult third;
        try {
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

            // While first is running (coalescable=false), next push inserts a fresh waiting row,
            // and the push after that merges into the new waiting row.
            second = varde.coalesce(SINGULAR, "entity-1", Counter.of(10, "w1"), Counter::sum);
            third = varde.coalesce(SINGULAR, "entity-1", Counter.of(20, "w2"), Counter::sum);
        } finally {
            singularEntered.set(null);
            singularRelease.set(null);
            release.countDown();
        }
        assertThat(firstRun.get(15, TimeUnit.SECONDS)).isEqualTo(1);

        assertThat(second).isNotNull();
        assertThat(second.status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(second.taskId()).isNotEqualTo(first.taskId());
        assertThat(third).isEqualTo(new PushResult(second.taskId(), PushResult.Status.COALESCED));

        assertThat(tester.step(SINGULAR)).isEqualTo(1);
        assertThat(singularObserved).containsExactly(
            Counter.of(1, "run1"),
            new Counter(30, List.of("w1", "w2")));
    }

    @Test
    void concurrentMergesAndConcurrentClaimLoseZeroUpdates() throws Exception {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // 1. High-contention concurrent merges onto a single waiting key (no claim yet)
        int writers = 12;
        CyclicBarrier barrier = new CyclicBarrier(writers);
        List<PushResult> results = new CopyOnWriteArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(writers)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < writers; i++) {
                int delta = i + 1;
                futures.add(pool.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    PushResult r = varde.coalesce(COUNTERS, "hot-key", Counter.of(delta, "t" + delta), Counter::sum);
                    assertThat(r).isNotNull();
                    results.add(r);
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }
        long expectedSum = writers * (writers + 1L) / 2;
        assertThat(results).hasSize(writers);
        assertThat(results.stream().filter(r -> r.status() == PushResult.Status.ENQUEUED).count()).isEqualTo(1);
        assertThat(results.stream().filter(r -> r.status() == PushResult.Status.COALESCED).count()).isEqualTo(writers - 1);
        assertThat(results.stream().map(PushResult::taskId).distinct()).hasSize(1);

        assertThat(tester.step(COUNTERS)).isEqualTo(1);
        assertThat(counterObserved).singleElement().satisfies(c -> {
            assertThat(c.total()).isEqualTo((int) expectedSum);
            assertThat(c.tags()).hasSize(writers);
        });

        // 2. Concurrent claim + coalesce-merge race: every increment must be delivered in either the claimed task
        //    or a fresh follow-up task — never dropped!
        counterObserved.clear();
        int rounds = 20;
        int incrementsPerRound = 4;
        long totalExpected = 0;
        try (ExecutorService pool = Executors.newFixedThreadPool(incrementsPerRound + 1)) {
            for (int round = 0; round < rounds; round++) {
                String key = "race-" + round;
                varde.coalesce(COUNTERS, key, Counter.of(1), Counter::sum);
                totalExpected += 1;

                CyclicBarrier raceBarrier = new CyclicBarrier(incrementsPerRound + 1);
                List<Future<?>> futures = new ArrayList<>();
                futures.add(pool.submit(() -> {
                    raceBarrier.await(10, TimeUnit.SECONDS);
                    tester.step(COUNTERS);
                    return null;
                }));
                for (int w = 0; w < incrementsPerRound; w++) {
                    totalExpected += 1;
                    futures.add(pool.submit(() -> {
                        raceBarrier.await(10, TimeUnit.SECONDS);
                        varde.coalesce(COUNTERS, key, Counter.of(1), Counter::sum);
                        return null;
                    }));
                }
                for (Future<?> f : futures) {
                    f.get(30, TimeUnit.SECONDS);
                }
            }
        }
        tester.drainOnly(COUNTERS);
        long actualTotal = counterObserved.stream().mapToLong(Counter::total).sum();
        assertThat(actualTotal).isEqualTo(totalExpected);
    }

    @Test
    void explicitConnectionCommitRollbackAndAutoCommit() throws Exception {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // 1. Rolled-back initial insert leaves nothing queued
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            PushResult res = varde.on(conn).coalesce(COUNTERS, "tx-init", Counter.of(99), Counter::sum);
            assertThat(res.status()).isEqualTo(PushResult.Status.ENQUEUED);
            conn.rollback();
        }
        assertThat(varde.admin().topic(COUNTERS).stats().ready()).isZero();

        // 2. Rolled-back merge leaves original queued row untouched
        PushResult base = varde.coalesce(COUNTERS, "tx-merge", Counter.of(10, "base"), Counter::sum);
        assertThat(base).isNotNull();

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            PushResult rolledBack = varde.on(conn).coalesce(COUNTERS, "tx-merge", Counter.of(50, "ghost"), Counter::sum);
            assertThat(rolledBack).isEqualTo(new PushResult(base.taskId(), PushResult.Status.COALESCED));
            conn.rollback();
        }

        // 3. Committed merge via varde.on(conn) updates row and afterCommit wakes
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.on(conn);
            PushResult committed = pusher.coalesce(COUNTERS, "tx-merge", Counter.of(5, "ok"), Counter::sum);
            assertThat(committed).isEqualTo(new PushResult(base.taskId(), PushResult.Status.COALESCED));
            conn.commit();
            pusher.afterCommit();
        }

        // 4. Auto-commit explicit connection merges atomically too
        try (Connection conn = ext.dataSource().getConnection()) {
            assertThat(conn.getAutoCommit()).isTrue();
            PushResult autoMerged = varde.on(conn).coalesce(COUNTERS, "tx-merge", Counter.of(3, "auto"), Counter::sum);
            assertThat(autoMerged).isEqualTo(new PushResult(base.taskId(), PushResult.Status.COALESCED));
            assertThat(conn.getAutoCommit()).isTrue();
        }

        assertThat(tester.step(COUNTERS)).isEqualTo(1);
        assertThat(counterObserved).containsExactly(new Counter(18, List.of("base", "ok", "auto")));
    }

    @Test
    void nullPayloadCombinationsAreHandledCleanly() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // (null, "incoming") -> "from-null:incoming"
        varde.coalesce(STRINGS, "n1", null, (a, b) -> "unused");
        varde.coalesce(STRINGS, "n1", "incoming", (a, b) -> (a == null ? "null" : a) + ":" + b);

        // ("existing", null) -> "existing:null"
        varde.coalesce(STRINGS, "n2", "existing", (a, b) -> "unused");
        varde.coalesce(STRINGS, "n2", null, (a, b) -> a + ":" + (b == null ? "null" : b));

        // (null, null) -> "both-null"
        varde.coalesce(STRINGS, "n3", null, (a, b) -> "unused");
        varde.coalesce(STRINGS, "n3", null, (a, b) -> a == null && b == null ? "both-null" : "unexpected");

        // ("a", "b") -> null
        varde.coalesce(STRINGS, "n4", "a", (a, b) -> "unused");
        varde.coalesce(STRINGS, "n4", "b", (a, b) -> null);

        tester.drainOnly(STRINGS);
        assertThat(stringObserved)
            .extracting(o -> o.identifier() + "=" + o.payload())
            .containsExactlyInAnyOrder("n1=null:incoming", "n2=existing:null", "n3=both-null", "n4=null");
    }

    @Test
    void mergerExceptionRollsBackAndPreservesExistingRow() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(STRINGS, "err-key", "original")
            .priority(2)
            .header("k", "orig")
            .coalesce((a, b) -> a + "+" + b);
        assertThat(first).isNotNull();

        assertThatThrownBy(() -> varde.draft(STRINGS, "err-key", "bad")
            .priority(9)
            .header("k", "new")
            .coalesce((a, b) -> {
                throw new IllegalStateException("merge failed: " + a + "/" + b);
            }))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("merge failed: original/bad");

        QueuedTask queued = varde.admin().topic(STRINGS).queuedTasks(null, 0, 10).stream()
            .filter(q -> q.taskId() == first.taskId()).findFirst().orElseThrow();
        assertThat(queued.priority()).isEqualTo(2);

        assertThat(tester.step(STRINGS)).isEqualTo(1);
        assertThat(stringObserved).singleElement().satisfies(o -> {
            assertThat(o.taskId()).isEqualTo(first.taskId());
            assertThat(o.payload()).isEqualTo("original");
            assertThat(o.headers()).containsOnly(Map.entry("k", "orig"));
        });
    }

    @Test
    void preservesCoalesceMetadataSemanticsAndSignals() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // Delayed task with priority 5 and a signal delivered while waiting
        PushResult first = varde.draft(STRINGS, "meta-key", "v1")
            .priority(5)
            .delay(Duration.ofMinutes(10))
            .header("rev", "1")
            .coalesce((a, b) -> a + "+" + b);
        assertThat(first).isNotNull();
        assertThat(varde.signal(READY_SIGNAL, "meta-key", "sig-ok")).isEqualTo(1);

        // Coalesce with lower priority (1), ready immediately (no delay -> LEAST promotes to stage 0), new headers
        PushResult second = varde.draft(STRINGS, "meta-key", "v2")
            .priority(1)
            .header("rev", "2")
            .coalesce((a, b) -> a + "+" + b);
        assertThat(second).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));

        // Promoted to READY immediately with GREATEST priority (5)
        TopicStats stats = varde.admin().topic(STRINGS).stats();
        assertThat(stats.ready()).isEqualTo(1);
        assertThat(stats.scheduled()).isZero();
        QueuedTask queued = varde.admin().topic(STRINGS).queuedTasks(null, 0, 10).stream()
            .filter(q -> q.taskId() == first.taskId()).findFirst().orElseThrow();
        assertThat(queued.priority()).isEqualTo(5);

        assertThat(tester.step(STRINGS)).isEqualTo(1);
        assertThat(stringObserved).singleElement().satisfies(o -> {
            assertThat(o.taskId()).isEqualTo(first.taskId());
            assertThat(o.payload()).isEqualTo("v1+v2");
            assertThat(o.headers()).containsOnly(Map.entry("rev", "2"));
            assertThat(o.signal()).isEqualTo("sig-ok");
        });
    }

    @Test
    void topicScopeStagingMergesOnSuccessAndRollsBackOnFailure() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        vardeRef.set(varde);

        PushResult d1 = varde.push(DRIVER, "ok-1", "first");
        PushResult d2 = varde.push(DRIVER, "fail", "ignored");
        PushResult d3 = varde.push(DRIVER, "ok-2", "second");
        assertThat(d1).isNotNull();
        assertThat(d2).isNotNull();
        assertThat(d3).isNotNull();

        tester.drainOnly(DRIVER);
        tester.drainOnly(STRINGS);

        assertThat(stringObserved).singleElement().satisfies(o -> {
            assertThat(o.identifier()).isEqualTo("staged-key");
            assertThat(o.payload()).isEqualTo("first+second");
            assertThat(o.parentId()).isEqualTo(d3.taskId());
            assertThat(o.rootId()).isEqualTo(d3.taskId());
        });
    }

    @Test
    void pushInterceptorAndObserverWorkWithCoalesceMerge() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        pushEvents.clear();
        interceptorPrefix.set("pre:");
        try {
            PushResult r1 = varde.coalesce(STRINGS, "obs-1", "a", (x, y) -> x + "|" + y);
            PushResult r2 = varde.coalesce(STRINGS, "obs-1", "b", (x, y) -> x + "|" + y);
            assertThat(r1).isNotNull();
            assertThat(r2).isEqualTo(new PushResult(r1.taskId(), PushResult.Status.COALESCED));

            assertThat(pushEvents)
                .filteredOn(e -> "obs-1".equals(e.identifier()))
                .extracting(TaskEvent.Pushed::status)
                .containsExactly(PushResult.Status.ENQUEUED, PushResult.Status.COALESCED);

            assertThat(tester.step(STRINGS)).isEqualTo(1);
            assertThat(stringObserved).singleElement().extracting(ObservedString::payload)
                .isEqualTo("pre:a|pre:b");
        } finally {
            interceptorPrefix.set(null);
        }
    }

    @Test
    void debounceCombinedWithCustomMergeSlidesRunAtAndAccumulatesPayload() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        Duration quiet = Duration.ofSeconds(10);
        Duration maxWait = Duration.ofSeconds(25);

        PushResult r1 = varde.draft(COUNTERS, "deb-m", Counter.of(1, "a")).debounce(quiet, maxWait).coalesce(Counter::sum);
        assertThat(r1).isNotNull();
        assertThat(r1.status()).isEqualTo(PushResult.Status.ENQUEUED);

        tester.advanceClock(Duration.ofSeconds(6));
        assertThat(tester.step(COUNTERS)).isZero();
        PushResult r2 = varde.draft(COUNTERS, "deb-m", Counter.of(2, "b")).debounce(quiet, maxWait).coalesce(Counter::sum);
        assertThat(r2).isEqualTo(new PushResult(r1.taskId(), PushResult.Status.COALESCED));

        tester.advanceClock(Duration.ofSeconds(9)); // t=15s, quiet ends at t=16s
        assertThat(tester.step(COUNTERS)).isZero();

        tester.advanceClock(Duration.ofSeconds(1)); // t=16s
        assertThat(tester.step(COUNTERS)).isEqualTo(1);
        assertThat(counterObserved).containsExactly(new Counter(3, List.of("a", "b")));
    }

    @Test
    void pushAllWithMultipleMergeDraftsAndMixedPlainCoalesce() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        BinaryOperator<@Nullable String> concat = (a, b) -> (a != null ? a : "") + "+" + (b != null ? b : "");

        List<PushResult> batch = varde.pushAll(List.of(
            TaskDraft.builder(STRINGS, "m-all").payload("a").coalesce().build(),
            TaskDraft.builder(STRINGS, "m-all").payload("b").coalesce(concat).build(),
            TaskDraft.builder(STRINGS, "m-all").payload("c").coalesce(concat).build()
        ));
        assertThat(batch).extracting(PushResult::status).containsExactly(
            PushResult.Status.ENQUEUED, PushResult.Status.COALESCED, PushResult.Status.COALESCED);
        assertThat(batch.get(1).taskId()).isEqualTo(batch.get(0).taskId());
        assertThat(batch.get(2).taskId()).isEqualTo(batch.get(0).taskId());

        assertThat(tester.step(STRINGS)).isEqualTo(1);
        assertThat(stringObserved).singleElement().extracting(ObservedString::payload).isEqualTo("a+b+c");
    }

    @Test
    void customCodecReceivesPersistedContentTypeDuringMerge() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        decodedContentTypes.clear();

        varde.coalesce(VERSIONED, "ver-1", new Versioned("one"), (a, b) -> b);
        varde.coalesce(VERSIONED, "ver-1", new Versioned("two"),
            (a, b) -> new Versioned((a != null ? a.value() : "") + "|" + (b != null ? b.value() : "")));

        assertThat(decodedContentTypes).containsExactly("v2");
        assertThat(tester.step(VERSIONED)).isEqualTo(1);
        assertThat(versionedObserved).singleElement().extracting(Versioned::value).isEqualTo("v2:v2:one|two");
    }

    @Test
    void maxPayloadBytesIsEnforcedOnMergedPayload() throws Exception {
        TopicRef<String> capped = TopicRef.of("cm-capped", String.class);
        List<String> seen = new CopyOnWriteArrayList<>();
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource())
                 .maxPayloadBytes(16)
                 .topic(capped, task -> {
                     if (task.payload() != null) {
                         seen.add(task.payload());
                     }
                     return Decision.success();
                 })
                 .build()) {
            varde.start();
            varde.admin().topic(capped).pause();

            PushResult first = varde.coalesce(capped, "sz-1", "12345678", (a, b) -> a + b);
            assertThat(first).isNotNull();

            // Incoming alone fits in 16 bytes, but merged string ("12345678" + "1234567890") exceeds 16 bytes
            assertThatThrownBy(() -> varde.coalesce(capped, "sz-1", "1234567890", (a, b) -> a + b))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload");

            varde.admin().topic(capped).resume();
            VardeTester.of(varde).drainOnly(capped);
            assertThat(seen).containsExactly("12345678");
        }
    }
}
