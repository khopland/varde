package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.engine.VardeEngine;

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
            .defaultTopicOptions(o -> o
                .replaceable(true)
                .pollInterval(Duration.ofMillis(20))
                .listeningPollInterval(Duration.ofMillis(50)))
            .build();
    }

    static final TopicRef<String> BH_ORDERS = TopicRef.of("bh-orders", String.class);
    static final TopicRef<Void> BH_NOTIFY = TopicRef.keyOnly("bh-notify");
    static final TopicRef<String> BH_CONN_TYPED = TopicRef.of("bh-conn-typed", String.class);
    static final TopicRef<Void> BH_CONN_KEY = TopicRef.keyOnly("bh-conn-key");
    static final TopicRef<String> BH_CHAIN_A = TopicRef.of("bh-chain-a", String.class);
    static final TopicRef<String> BH_CHAIN_B = TopicRef.of("bh-chain-b", String.class);
    static final TopicRef<Void> BH_CHAIN_C = TopicRef.keyOnly("bh-chain-c");
    static final TopicRef<String> BH_ESCAPE_SRC = TopicRef.of("bh-escape-src", String.class);
    static final TopicRef<String> BH_ESCAPE_DST = TopicRef.of("bh-escape-dst", String.class);
    static final TopicRef<Void> BH_ESCAPE_HOOK = TopicRef.keyOnly("bh-escape-hook");
    static final TopicRef<String> BH_OUTSIDE_T = TopicRef.of("bh-outside-t", String.class);
    static final TopicRef<Void> BH_OUTSIDE_K = TopicRef.keyOnly("bh-outside-k");
    static final TopicRef<String> BH_BATCH_IN = TopicRef.of("bh-batch-in", String.class);
    static final TopicRef<Void> BH_BATCH_OUT = TopicRef.keyOnly("bh-batch-out");
    static final TopicRef<String> BH_FREEZE_LATE = TopicRef.of("bh-freeze-late", String.class);

    @Test
    void topicAndKeyTopicSupportAllDirectOperationsAndPreStartRegistration() throws Exception {
        Map<String, String> receivedOrders = new ConcurrentHashMap<>();
        AtomicReference<Map<String, String>> draftHeaders = new AtomicReference<>();
        CountDownLatch ordersDone = new CountDownLatch(7);
        List<String> receivedKeys = new CopyOnWriteArrayList<>();
        CountDownLatch keysDone = new CountDownLatch(5);

        class OrdersHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_ORDERS; }
            @Override
            public Decision handle(Task<String> task) {
                receivedOrders.put(task.identifier(), task.payload() != null ? task.payload() : "");
                if ("o-draft".equals(task.identifier())) {
                    draftHeaders.set(task.headers());
                }
                ordersDone.countDown();
                return Decision.success();
            }
        }
        class NotifyHandler implements TopicHandler<Void> {
            @Override public TopicRef<Void> topic() { return BH_NOTIFY; }
            @Override
            public Decision handle(Task<Void> task) {
                receivedKeys.add(task.identifier());
                keysDone.countDown();
                return Decision.success();
            }
        }

        try (Varde varde = newEngine()) {
            // Handles created BEFORE start() and handlers registered before start() (zero circular dependency)
            Topic<String> orders = varde.topic(BH_ORDERS);
            Topic<Void> notifications = varde.topic(BH_NOTIFY);

            varde.register(new OrdersHandler());
            varde.register(new NotifyHandler());
            varde.start();

            // Pause briefly to verify replace, coalesce, dedup, and cancelPending deterministically
            varde.admin().topic(BH_ORDERS).pause();
            varde.admin().topic(BH_NOTIFY).pause();

            PushResult first = orders.push("o-1", "v1");
            assertThat(first).isNotNull();
            assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

            PushResult replaced = orders.replace("o-1", "v2");
            assertThat(replaced).isNotNull();
            assertThat(replaced.status()).isEqualTo(PushResult.Status.ENQUEUED);

            PushResult c1 = orders.coalesce("o-coal", "c1");
            PushResult c2 = orders.coalesce("o-coal", "c2");
            assertThat(c1).isNotNull();
            assertThat(c2).isNotNull();
            assertThat(c2.status()).isEqualTo(PushResult.Status.COALESCED);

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

            orders.draft("o-delayed", "later").delay(Duration.ofHours(1)).push();
            assertThat(varde.admin().topic(BH_ORDERS).stats().scheduled()).isEqualTo(1);
            assertThat(orders.cancelPending("o-delayed")).isEqualTo(1);

            List<PushResult> batchRes = orders.pushAll(List.of(
                Topic.Entry.of("o-b1", "b1"),
                Topic.Entry.of("o-b2", "b2")));
            assertThat(batchRes).hasSize(2);
            orders.replaceAll(Map.of("o-b1", "b1-replaced"));
            orders.pushAll(List.of("ext-1", "ext-2"), s -> "id-" + s);

            PushResult k1 = notifications.push("order-1");
            assertThat(k1).isNotNull();
            notifications.replace("order-1");
            PushResult kc1 = notifications.coalesce("order-c");
            PushResult kc2 = notifications.coalesce("order-c");
            assertThat(kc1).isNotNull();
            assertThat(kc2).isNotNull();
            assertThat(kc2.status()).isEqualTo(PushResult.Status.COALESCED);
            notifications.pushKeys(List.of("order-2", "order-3"));
            notifications.replaceKeys(List.of("order-2"));
            notifications.draft("order-4").header("k", "v").push();

            varde.admin().topic(BH_ORDERS).resume();
            varde.admin().topic(BH_NOTIFY).resume();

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
            assertThat(receivedKeys).containsExactlyInAnyOrder("order-1", "order-c", "order-2", "order-3", "order-4");
        }
    }

    @Test
    void explicitConnectionPusherCommitsAtomicallyAndWakesOnAfterCommit() throws Exception {
        List<String> typedSeen = new CopyOnWriteArrayList<>();
        List<String> keySeen = new CopyOnWriteArrayList<>();
        CountDownLatch typedLatch = new CountDownLatch(2);
        CountDownLatch keyLatch = new CountDownLatch(2);

        class SlowTypedHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_CONN_TYPED; }
            @Override
            public void configure(TopicOptions.Builder o) {
                o.pollInterval(Duration.ofSeconds(30)).listeningPollInterval(Duration.ofSeconds(30));
            }
            @Override
            public Decision handle(Task<String> task) {
                typedSeen.add(task.identifier() + "=" + task.payload());
                typedLatch.countDown();
                return Decision.success();
            }
        }
        class SlowKeyHandler implements TopicHandler<Void> {
            @Override public TopicRef<Void> topic() { return BH_CONN_KEY; }
            @Override
            public void configure(TopicOptions.Builder o) {
                o.pollInterval(Duration.ofSeconds(30)).listeningPollInterval(Duration.ofSeconds(30));
            }
            @Override
            public Decision handle(Task<Void> task) {
                keySeen.add(task.identifier());
                keyLatch.countDown();
                return Decision.success();
            }
        }

        try (Varde varde = newEngine()) {
            Topic<String> typed = varde.topic(BH_CONN_TYPED);
            Topic<Void> keyed = varde.topic(BH_CONN_KEY);
            varde.register(new SlowTypedHandler());
            varde.register(new SlowKeyHandler());
            varde.start();

            VardeEngine engine = (VardeEngine) varde;
            awaitTrue(engine::isListening);

            try (Connection conn = dataSource.getConnection()) {
                conn.setAutoCommit(false);
                typed.on(conn).push("rolled-back", "nope");
                keyed.on(conn).push("key-rolled-back");
                conn.rollback();
            }

            try (Connection conn = dataSource.getConnection()) {
                conn.setAutoCommit(false);
                Topic.ConnectionPusher<String> tp = typed.on(conn);
                Topic.ConnectionPusher<Void> kp = keyed.on(conn);

                tp.push("c-1", "one");
                tp.draft("c-2", "two").header("tx", "yes").push();
                kp.pushKeys(List.of("k-1", "k-2"));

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

    @Test
    void scopedValueChainingInTaskHandlerPreservesLineageAndRollsBackOnFailure() throws Exception {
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

        try (Varde varde = newEngine()) {
            Topic<String> stepA = varde.topic(BH_CHAIN_A);
            Topic<String> stepB = varde.topic(BH_CHAIN_B);

            class HandlerA implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_CHAIN_A; }
                @Override
                public Decision handle(Task<String> task) {
                    if ("fail-me".equals(task.identifier())) {
                        assertThat(stepB.push("should-not-exist", "ghost")).isNull();
                        failedHandled.countDown();
                        return Decision.deadLetter(new IllegalStateException("boom"));
                    }
                    aId.set(task.id());
                    assertThat(stepB.draft(task.identifier(), task.payload() + "->B").push()).isNull();
                    return Decision.success();
                }
            }
            class HandlerB implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_CHAIN_B; }
                @Override
                public Decision handle(Task<String> task) {
                    bId.set(task.id());
                    bParent.set(task.parentId());
                    bRoot.set(task.rootId());
                    bPayloads.add(task.payload() != null ? task.payload() : "");
                    return Decision.next(BH_CHAIN_C);
                }
            }
            class HandlerC implements TopicHandler<Void> {
        @Override public TopicRef<Void> topic() { return BH_CHAIN_C; }
                @Override
                public Decision handle(Task<Void> task) {
                    cParent.set(task.parentId());
                    cRoot.set(task.rootId());
                    cIdent.set(task.identifier());
                    chainFinished.countDown();
                    return Decision.success();
                }
            }

            varde.register(new HandlerA());
            varde.register(new HandlerB());
            varde.register(new HandlerC());
            varde.start();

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

    @Test
    void explicitFromTaskEscapeHatchWorksAcrossThreadHopsAndCommitHooksBindScope() throws Exception {
        AtomicReference<Long> srcId = new AtomicReference<>();
        List<String> dstEvents = new CopyOnWriteArrayList<>();
        Map<String, Long> dstParents = new ConcurrentHashMap<>();
        CountDownLatch dstLatch = new CountDownLatch(2);
        CountDownLatch hookLatch = new CountDownLatch(1);
        AtomicReference<Long> hookParent = new AtomicReference<>();

        try (Varde varde = newEngine()) {
            Topic<String> dest = varde.topic(BH_ESCAPE_DST);
            Topic<Void> hookDest = varde.topic(BH_ESCAPE_HOOK);

            class SrcHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_ESCAPE_SRC; }
                @Override
                public Decision handle(Task<String> task) throws Exception {
                    srcId.set(task.id());
                    Thread hopped = Thread.ofVirtual().start(() -> {
                        assertThat(TopicScope.isBound()).isFalse();
                        dest.from(task).sameKey("via-from-task");
                        task.push(BH_ESCAPE_DST, "explicit-id", "via-task-push");
                    });
                    hopped.join(3000);

                    task.onCommit(_ -> hookDest.sameKey());
                    return Decision.success();
                }
            }
            class DstHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_ESCAPE_DST; }
                @Override
                public Decision handle(Task<String> task) {
                    dstEvents.add(task.identifier() + "=" + task.payload());
                    if (task.parentId() != null) {
                        dstParents.put(task.identifier(), task.parentId());
                    }
                    dstLatch.countDown();
                    return Decision.success();
                }
            }
            class HookHandler implements TopicHandler<Void> {
        @Override public TopicRef<Void> topic() { return BH_ESCAPE_HOOK; }
                @Override
                public Decision handle(Task<Void> task) {
                    hookParent.set(task.parentId());
                    hookLatch.countDown();
                    return Decision.success();
                }
            }

            varde.register(new SrcHandler());
            varde.register(new DstHandler());
            varde.register(new HookHandler());
            varde.start();

            varde.push(BH_ESCAPE_SRC, "hop-1", "go");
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

    @Test
    void sameKeyAndDecisionNextFailFastOutsideTopicScope() {
        try (Varde varde = newEngine()) {
            Topic<String> t = varde.topic(BH_OUTSIDE_T);
            Topic<Void> k = varde.topic(BH_OUTSIDE_K);

            assertThat(TopicScope.isBound()).isFalse();
            assertThat(TopicScope.current()).isNull();
            assertThatThrownBy(TopicScope::requireCurrent).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> t.sameKey("x")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(k::sameKey).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> Decision.next(t, "x")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> Decision.next(k)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> Decision.next(BH_OUTSIDE_T, "x")).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> Decision.next(BH_OUTSIDE_K)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void registeringHandlerAfterStartFailsFast() {
        class LateHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_FREEZE_LATE; }
            @Override public Decision handle(Task<String> task) { return Decision.success(); }
        }
        try (Varde varde = newEngine()) {
            varde.start();
            assertThatThrownBy(() -> varde.register(new LateHandler()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("after Varde has started");
        }
    }

    @Test
    void batchHandlerCanScopePerTaskWithTopicScopeRun() throws Exception {
        Map<String, Long> parentByKey = new ConcurrentHashMap<>();
        Map<String, Long> inIds = new ConcurrentHashMap<>();
        CountDownLatch outDone = new CountDownLatch(2);
        AtomicBoolean scopeWasUnboundInBatch = new AtomicBoolean();

        class BatchInHandler implements BatchTopicHandler<String> {
        @Override public TopicRef<String> topic() { return BH_BATCH_IN; }
            @Override
            public Map<Long, Decision> handle(List<Task<String>> batch) {
                scopeWasUnboundInBatch.set(!TopicScope.isBound());
                Map<Long, Decision> decisions = new LinkedHashMap<>();
                for (Task<String> task : batch) {
                    inIds.put(task.identifier(), task.id());
                    Decision d = TopicScope.call(task, () -> Decision.next(BH_BATCH_OUT));
                    decisions.put(task.id(), d);
                }
                return decisions;
            }
        }
        class BatchOutHandler implements TopicHandler<Void> {
        @Override public TopicRef<Void> topic() { return BH_BATCH_OUT; }
            @Override
            public Decision handle(Task<Void> task) {
                if (task.parentId() != null) {
                    parentByKey.put(task.identifier(), task.parentId());
                }
                outDone.countDown();
                return Decision.success();
            }
        }

        try (Varde varde = newEngine()) {
            varde.register(new BatchInHandler());
            varde.register(new BatchOutHandler());
            varde.start();

            varde.topic(BH_BATCH_IN).pushAll(List.of(Topic.Entry.of("bk-1", "v1"), Topic.Entry.of("bk-2", "v2")));
            assertThat(outDone.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(scopeWasUnboundInBatch.get()).isTrue();
            assertThat(parentByKey.get("bk-1")).isEqualTo(inIds.get("bk-1"));
            assertThat(parentByKey.get("bk-2")).isEqualTo(inIds.get("bk-2"));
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
