package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.steps.Mode;
import io.github.khopland.varde.steps.Steps;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BoundHandlesAndChainingTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource dataSource;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
        cfg.setMaximumPoolSize(10);
        dataSource = new HikariDataSource(cfg);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (dataSource != null) {
            dataSource.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    private static Varde newEngine() {
        return Varde.builder(dataSource)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(5))
            .build();
    }

    private static TopicOptions fastOptions() {
        return TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .listeningPollInterval(Duration.ofMillis(50))
            .build();
    }

    @Test
    void topicAndKeyTopicPushBeforeHandlerBindingAndSupportAllDirectOperations() throws Exception {
        try (Varde varde = newEngine()) {
            // Handles created BEFORE start() and BEFORE any handler is mounted (zero circular dependency)
            Topic<String> orders = varde.topic("bh-orders", String.class, fastOptions());
            KeyTopic notifications = varde.keyTopic("bh-notify").withOptions(b -> b
                .pollInterval(Duration.ofMillis(20))
                .listeningPollInterval(Duration.ofMillis(50)));

            varde.start();

            // Direct pushes before any handler is bound
            PushResult first = orders.push("o-1", "v1");
            assertThat(first).isNotNull();
            assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

            // Replace supersedes waiting o-1
            PushResult replaced = orders.replace("o-1", "v2");
            assertThat(replaced).isNotNull();
            assertThat(replaced.status()).isEqualTo(PushResult.Status.ENQUEUED);

            // Coalesce merges into a single waiting task
            PushResult c1 = orders.coalesce("o-coal", "c1");
            PushResult c2 = orders.coalesce("o-coal", "c2");
            assertThat(c1).isNotNull();
            assertThat(c2).isNotNull();
            assertThat(c2.status()).isEqualTo(PushResult.Status.COALESCED);

            // Draft with headers, priority, dedupKey, and delay
            PushResult drafted = orders.draft("o-draft", "draft-payload")
                .header("source", "api")
                .priority(5)
                .dedupKey("dedup-o-draft")
                .push();
            PushResult deduped = orders.draft("o-draft", "draft-payload-2")
                .dedupKey("dedup-o-draft")
                .push();
            assertThat(drafted).isNotNull();
            assertThat(deduped).isNotNull();
            assertThat(deduped.status()).isEqualTo(PushResult.Status.DEDUPLICATED);

            // Delayed draft stays scheduled
            orders.draft("o-delayed", "later").delay(Duration.ofHours(1)).push();
            assertThat(varde.admin().stats(orders.ref()).scheduled()).isEqualTo(1);
            assertThat(orders.cancelPending("o-delayed")).isEqualTo(1);

            // Batch pushes: entries, map, extractor
            List<PushResult> batchRes = orders.pushAll(List.of(
                Topic.Entry.of("o-b1", "b1"),
                Topic.Entry.of("o-b2", "b2")));
            assertThat(batchRes).hasSize(2);
            orders.replaceAll(Map.of("o-b1", "b1-replaced"));
            orders.pushAll(List.of("ext-1", "ext-2"), s -> "id-" + s);

            // KeyTopic direct pushes (zero Void/null noise)
            PushResult k1 = notifications.push("part-1");
            assertThat(k1).isNotNull();
            notifications.replace("part-1");
            PushResult kc1 = notifications.coalesce("part-c");
            PushResult kc2 = notifications.coalesce("part-c");
            assertThat(kc1).isNotNull();
            assertThat(kc2).isNotNull();
            assertThat(kc2.status()).isEqualTo(PushResult.Status.COALESCED);
            notifications.pushAll(List.of("part-2", "part-3"));
            notifications.replaceAll(List.of("part-2"));
            notifications.draft("part-4").header("k", "v").push();

            // Now mount handlers AFTER pushes are already queued
            Map<String, String> receivedOrders = new ConcurrentHashMap<>();
            AtomicReference<Map<String, String>> draftHeaders = new AtomicReference<>();
            CountDownLatch ordersDone = new CountDownLatch(7);

            List<String> receivedKeys = new CopyOnWriteArrayList<>();
            CountDownLatch keysDone = new CountDownLatch(5);

            try (VardeBinding _ = VardeBinding.of(
                orders.handle(task -> {
                    receivedOrders.put(task.identifier(), task.payload() != null ? task.payload() : "");
                    if ("o-draft".equals(task.identifier())) {
                        draftHeaders.set(task.headers());
                    }
                    ordersDone.countDown();
                    return Decision.success();
                }),
                notifications.handleKey(key -> {
                    receivedKeys.add(key);
                    keysDone.countDown();
                    return Decision.success();
                })
            )) {
                assertThat(ordersDone.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(keysDone.await(5, TimeUnit.SECONDS)).isTrue();

                assertThat(receivedOrders).containsOnly(
                    Map.entry("o-1", "v2"),
                    Map.entry("o-coal", "c2"),
                    Map.entry("o-draft", "draft-payload"),
                    Map.entry("o-b1", "b1-replaced"),
                    Map.entry("o-b2", "b2"),
                    Map.entry("id-ext-1", "ext-1"),
                    Map.entry("id-ext-2", "ext-2")
                );
                assertThat(draftHeaders.get()).containsEntry("source", "api");
                assertThat(receivedKeys).containsExactlyInAnyOrder("part-1", "part-c", "part-2", "part-3", "part-4");
            }
        }
    }

    @Test
    void explicitConnectionPusherCommitsAtomicallyAndWakesOnAfterCommit() throws Exception {
        try (Varde varde = newEngine()) {
            // Long poll interval so only afterCommit() wake-up delivers quickly
            TopicOptions slowPoll = TopicOptions.builder()
                .pollInterval(Duration.ofSeconds(30))
                .listeningPollInterval(Duration.ofSeconds(30))
                .build();
            Topic<String> typed = varde.topic("bh-conn-typed", String.class, slowPoll);
            KeyTopic keyed = varde.keyTopic("bh-conn-key", slowPoll);

            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            awaitTrue(engine::isListening);

            List<String> typedSeen = new CopyOnWriteArrayList<>();
            List<String> keySeen = new CopyOnWriteArrayList<>();
            CountDownLatch typedLatch = new CountDownLatch(2);
            CountDownLatch keyLatch = new CountDownLatch(2);

            try (VardeBinding _ = typed.handle(task -> {
                    typedSeen.add(task.identifier() + "=" + task.payload());
                    typedLatch.countDown();
                    return Decision.success();
                }).and(keyed.handleKey(id -> {
                    keySeen.add(id);
                    keyLatch.countDown();
                    return Decision.success();
                }))) {

                // Rolled-back transaction must NOT enqueue tasks
                try (Connection conn = dataSource.getConnection()) {
                    conn.setAutoCommit(false);
                    typed.on(conn).push("rolled-back", "nope");
                    keyed.on(conn).push("key-rolled-back");
                    conn.rollback();
                }

                // Committed transaction + afterCommit() wakes workers immediately
                try (Connection conn = dataSource.getConnection()) {
                    conn.setAutoCommit(false);
                    Topic.ConnectionPusher<String> tp = typed.on(conn);
                    KeyTopic.ConnectionPusher kp = keyed.on(conn);

                    tp.push("c-1", "one");
                    tp.draft("c-2", "two").header("tx", "yes").push();
                    kp.pushAll(List.of("k-1", "k-2"));

                    conn.commit();
                    tp.afterCommit();
                    kp.afterCommit();
                }

                assertThat(typedLatch.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(keyLatch.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(typedSeen).containsExactlyInAnyOrder("c-1=one", "c-2=two");
                assertThat(keySeen).containsExactlyInAnyOrder("k-1", "k-2");
            }
        }
    }

    @Test
    void scopedValueChainingInTaskHandlerPreservesLineageAndRollsBackOnFailure() throws Exception {
        try (Varde varde = newEngine()) {
            Topic<String> stepA = varde.topic("bh-chain-a", String.class, fastOptions());
            Topic<String> stepB = varde.topic("bh-chain-b", String.class, fastOptions());
            KeyTopic stepC = varde.keyTopic("bh-chain-c", fastOptions());

            varde.start();

            AtomicReference<Long> aId = new AtomicReference<>();
            AtomicReference<Long> bId = new AtomicReference<>();
            AtomicReference<Long> bParent = new AtomicReference<>();
            AtomicReference<Long> bRoot = new AtomicReference<>();
            AtomicReference<Long> cParent = new AtomicReference<>();
            AtomicReference<Long> cRoot = new AtomicReference<>();
            AtomicReference<String> cIdent = new AtomicReference<>();
            List<String> bPayloads = new CopyOnWriteArrayList<>();
            CountDownLatch chainFinished = new CountDownLatch(1);
            CountDownLatch failedHandled = new CountDownLatch(1);

            try (VardeBinding _ = VardeBinding.of(
                stepA.handle(task -> {
                    if ("fail-me".equals(task.identifier())) {
                        // Stage downstream push, then fail — must NOT be committed!
                        assertThat(stepB.push("should-not-exist", "ghost")).isNull();
                        failedHandled.countDown();
                        return Decision.deadLetter(new IllegalStateException("boom"));
                    }
                    aId.set(task.id());
                    // Staged push inside TopicScope returns null
                    assertThat(stepB.draft(task.identifier(), task.payload() + "->B").push()).isNull();
                    return Decision.success();
                }),
                stepB.handle(task -> {
                    bId.set(task.id());
                    bParent.set(task.parentId());
                    bRoot.set(task.rootId());
                    bPayloads.add(task.payload() != null ? task.payload() : "");
                    // Linear chaining helper Decision.next(keyTopic) reuses task.identifier()
                    return Decision.next(stepC);
                }),
                stepC.handle(task -> {
                    cParent.set(task.parentId());
                    cRoot.set(task.rootId());
                    cIdent.set(task.identifier());
                    chainFinished.countDown();
                    return Decision.success();
                })
            )) {
                stepA.push("fail-me", "bad");
                assertThat(failedHandled.await(3, TimeUnit.SECONDS)).isTrue();

                stepA.push("ord-42", "start");
                assertThat(chainFinished.await(5, TimeUnit.SECONDS)).isTrue();

                assertThat(bPayloads).containsExactly("start->B");
                assertThat(bParent.get()).isEqualTo(aId.get());
                assertThat(bRoot.get()).isEqualTo(aId.get());
                assertThat(cParent.get()).isEqualTo(bId.get());
                assertThat(cRoot.get()).isEqualTo(aId.get());
                assertThat(cIdent.get()).isEqualTo("ord-42");
            }
        }
    }

    @Test
    void scopedValueChainingInPipelineWithEachIsolatesParallelTasksAndRollsBackFailedSiblings() throws Exception {
        try (Varde varde = newEngine()) {
            TopicOptions batchOpts = TopicOptions.builder()
                .concurrency(1)
                .batchSize(10)
                .pollInterval(Duration.ofMillis(20))
                .listeningPollInterval(Duration.ofMillis(50))
                .build();
            Topic<String> ingress = varde.topic("bh-pipe-in", String.class, batchOpts);
            Topic<String> egress = varde.topic("bh-pipe-out", String.class, fastOptions());

            varde.start();

            Map<String, Long> ingressIds = new ConcurrentHashMap<>();
            Map<String, Long> egressParents = new ConcurrentHashMap<>();
            Map<String, String> egressPayloads = new ConcurrentHashMap<>();
            CountDownLatch egressDone = new CountDownLatch(3);
            CountDownLatch filteredDone = new CountDownLatch(1);

            try (VardeBinding _ = VardeBinding.of(
                ingress.handlePipeline(p -> p
                    .withEach(Mode.PARALLEL, Steps.each((task, _) -> {
                        assertThat(TopicScope.isBound()).isTrue();
                        assertThat(TopicScope.current()).isSameAs(task);
                        ingressIds.put(task.identifier(), task.id());
                        if ("drop-me".equals(task.identifier())) {
                            egress.sameKey("should-never-commit");
                            filteredDone.countDown();
                            return Decision.filtered("not eligible");
                        }
                        return Decision.next(egress, "processed:" + task.payload());
                    }))
                ),
                egress.handle(task -> {
                    if (task.parentId() != null) {
                        egressParents.put(task.identifier(), task.parentId());
                    }
                    egressPayloads.put(task.identifier(), task.payload() != null ? task.payload() : "");
                    egressDone.countDown();
                    return Decision.success();
                })
            )) {
                ingress.pushAll(List.of(
                    Topic.Entry.of("p-1", "a"),
                    Topic.Entry.of("p-2", "b"),
                    Topic.Entry.of("p-3", "c"),
                    Topic.Entry.of("drop-me", "x")
                ));

                assertThat(egressDone.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(filteredDone.await(5, TimeUnit.SECONDS)).isTrue();
                Thread.sleep(100);

                assertThat(egressPayloads).containsOnly(
                    Map.entry("p-1", "processed:a"),
                    Map.entry("p-2", "processed:b"),
                    Map.entry("p-3", "processed:c")
                );
                assertThat(egressParents.get("p-1")).isEqualTo(ingressIds.get("p-1"));
                assertThat(egressParents.get("p-2")).isEqualTo(ingressIds.get("p-2"));
                assertThat(egressParents.get("p-3")).isEqualTo(ingressIds.get("p-3"));
            }
        }
    }

    @Test
    void explicitFromTaskEscapeHatchWorksAcrossThreadHopsAndCommitHooksBindScope() throws Exception {
        try (Varde varde = newEngine()) {
            Topic<String> source = varde.topic("bh-escape-src", String.class, fastOptions());
            Topic<String> dest = varde.topic("bh-escape-dst", String.class, fastOptions());
            KeyTopic hookDest = varde.keyTopic("bh-escape-hook", fastOptions());

            varde.start();

            AtomicReference<Long> srcId = new AtomicReference<>();
            List<String> dstEvents = new CopyOnWriteArrayList<>();
            Map<String, Long> dstParents = new ConcurrentHashMap<>();
            CountDownLatch dstLatch = new CountDownLatch(2);
            CountDownLatch hookLatch = new CountDownLatch(1);
            AtomicReference<Long> hookParent = new AtomicReference<>();

            try (VardeBinding _ = VardeBinding.of(
                source.handle(task -> {
                    srcId.set(task.id());
                    // Simulate thread-hopping (e.g. Kotlin coroutine dispatcher switch) where TopicScope is NOT bound
                    Thread hopped = Thread.ofVirtual().start(() -> {
                        assertThat(TopicScope.isBound()).isFalse();
                        dest.from(task).sameKey("via-from-task");
                        task.push(dest, "explicit-id", "via-task-push");
                    });
                    hopped.join(3000);

                    // CommitHook also runs with TopicScope bound to this task
                    task.onCommit(_ -> hookDest.sameKey());
                    return Decision.success();
                }),
                dest.handle(task -> {
                    dstEvents.add(task.identifier() + "=" + task.payload());
                    if (task.parentId() != null) {
                        dstParents.put(task.identifier(), task.parentId());
                    }
                    dstLatch.countDown();
                    return Decision.success();
                }),
                hookDest.handle(task -> {
                    hookParent.set(task.parentId());
                    hookLatch.countDown();
                    return Decision.success();
                })
            )) {
                source.push("hop-1", "go");
                assertThat(dstLatch.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(hookLatch.await(5, TimeUnit.SECONDS)).isTrue();

                assertThat(dstEvents).containsExactlyInAnyOrder(
                    "hop-1=via-from-task",
                    "explicit-id=via-task-push"
                );
                assertThat(dstParents.get("hop-1")).isEqualTo(srcId.get());
                assertThat(dstParents.get("explicit-id")).isEqualTo(srcId.get());
                assertThat(hookParent.get()).isEqualTo(srcId.get());
            }
        }
    }

    @Test
    void sameKeyAndDecisionNextFailFastOutsideTopicScope() {
        try (Varde varde = newEngine()) {
            Topic<String> t = varde.topic("bh-outside-t", String.class);
            KeyTopic k = varde.keyTopic("bh-outside-k");

            assertThat(TopicScope.isBound()).isFalse();
            assertThat(TopicScope.current()).isNull();
            assertThatThrownBy(TopicScope::requireCurrent).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> t.sameKey("x")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(k::sameKey).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> Decision.next(t, "x")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> Decision.next(k)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void vardeBindingComposesClosesInReverseOrderIsIdempotentAndUnmountsAtRuntime() throws Exception {
        // Pure unit checks for VardeBinding composition & error handling
        List<String> closedOrder = new ArrayList<>();
        VardeBinding b1 = () -> closedOrder.add("b1");
        VardeBinding b2 = () -> {
            closedOrder.add("b2");
            throw new IllegalStateException("b2-fail");
        };
        VardeBinding b3 = () -> closedOrder.add("b3");
        VardeBinding composed = VardeBinding.of(b1, b2, b3);

        assertThatThrownBy(composed::close)
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("b2-fail");
        // All three ran in reverse order despite b2 throwing
        assertThat(closedOrder).containsExactly("b3", "b2", "b1");
        // Second close is a no-op
        composed.close();
        assertThat(closedOrder).containsExactly("b3", "b2", "b1");

        // Runtime unmount + remount via VardeBinding
        try (Varde varde = newEngine()) {
            Topic<String> dynamic = varde.topic("bh-binding-dyn", String.class, fastOptions());
            Topic<String> sibling = varde.topic("bh-binding-sib", String.class, fastOptions());
            varde.start();

            AtomicInteger dynCount = new AtomicInteger();
            AtomicInteger sibCount = new AtomicInteger();
            CountDownLatch firstHandled = new CountDownLatch(1);

            VardeBinding dynBinding = dynamic.handle(_ -> {
                dynCount.incrementAndGet();
                firstHandled.countDown();
                return Decision.success();
            });
            VardeBinding sibBinding = sibling.handle(_ -> {
                sibCount.incrementAndGet();
                return Decision.success();
            });

            try (VardeBinding _ = sibBinding) {
                dynamic.push("d1", "one");
                assertThat(firstHandled.await(3, TimeUnit.SECONDS)).isTrue();

                // Close dynamic binding -> unmounts dynamic only; sibling keeps working
                dynBinding.close();
                dynBinding.close(); // idempotent

                dynamic.push("d2", "queued-while-unmounted");
                sibling.push("s1", "still-running");
                awaitTrue(() -> sibCount.get() == 1);
                Thread.sleep(100);
                assertThat(dynCount.get()).isEqualTo(1);
                assertThat(varde.admin().stats(dynamic.ref()).ready()).isEqualTo(1);

                // Remount picks up d2; closing the old dynBinding again must NOT unmount the new one
                CountDownLatch remounted = new CountDownLatch(1);
                try (VardeBinding _ = dynamic.handle(_ -> {
                    remounted.countDown();
                    return Decision.success();
                })) {
                    dynBinding.close();
                    assertThat(remounted.await(3, TimeUnit.SECONDS)).isTrue();
                }
            }
        }
    }

    @Test
    void batchHandlerCanScopePerTaskWithTopicScopeRun() throws Exception {
        try (Varde varde = newEngine()) {
            Topic<String> batchIn = varde.topic("bh-batch-in", String.class, fastOptions());
            KeyTopic batchOut = varde.keyTopic("bh-batch-out", fastOptions());
            varde.start();

            Map<String, Long> parentByKey = new ConcurrentHashMap<>();
            Map<String, Long> inIds = new ConcurrentHashMap<>();
            CountDownLatch outDone = new CountDownLatch(2);
            AtomicBoolean scopeWasUnboundInBatch = new AtomicBoolean();

            try (VardeBinding _ = VardeBinding.of(
                batchIn.handleBatch(batch -> {
                    scopeWasUnboundInBatch.set(!TopicScope.isBound());
                    Map<Long, Decision> decisions = new LinkedHashMap<>();
                    for (Task<String> task : batch) {
                        inIds.put(task.identifier(), task.id());
                        Decision d = TopicScope.call(task, () -> Decision.next(batchOut));
                        decisions.put(task.id(), d);
                    }
                    return decisions;
                }),
                batchOut.handle(task -> {
                    if (task.parentId() != null) {
                        parentByKey.put(task.identifier(), task.parentId());
                    }
                    outDone.countDown();
                    return Decision.success();
                })
            )) {
                batchIn.pushAll(List.of(Topic.Entry.of("bk-1", "v1"), Topic.Entry.of("bk-2", "v2")));
                assertThat(outDone.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(scopeWasUnboundInBatch.get()).isTrue();
                assertThat(parentByKey.get("bk-1")).isEqualTo(inIds.get("bk-1"));
                assertThat(parentByKey.get("bk-2")).isEqualTo(inIds.get("bk-2"));
            }
        }
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
