package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.time.Year;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.engine.TopicFamilySync;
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

class TopicFamilyTest {

    enum Region {
        NORTH,
        SOUTH
    }

    record TenantKey(String code) {}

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
        cfg.setMaximumPoolSize(16);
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
    void builtInAndCustomCodecsNamingPerKeyOptionsAndValidation() {
        try (Varde varde = newEngine()) {
            // Built-in codecs: Year, String, Integer, Long, Enum
            TopicFamily<Year, String> yearly = varde.yearlyTopic("tf-yearly", String.class)
                .keys(Year.of(2025), Year.of(2026));
            assertThat(yearly.topicName(Year.of(2026))).isEqualTo("tf-yearly-2026");
            assertThat(yearly.activeKeys()).containsExactly(Year.of(2025), Year.of(2026));
            assertThat(yearly.activeKeyStrings()).containsExactly("2025", "2026");

            KeyTopicFamily<String> strFamily = varde.keyTopicFamily("tf-str", String.class)
                .naming(k -> "custom/" + k)
                .options(k -> TopicOptions.builder().concurrency("vip".equals(k) ? 8 : 2).build())
                .keys("vip", "std");
            assertThat(strFamily.topicName("vip")).isEqualTo("custom/vip");
            assertThat(strFamily.at("vip").options().concurrency()).isEqualTo(8);
            assertThat(strFamily.at("std").options().concurrency()).isEqualTo(2);

            TopicFamily<Integer, String> intFamily = varde.topicFamily("tf-int", Integer.class, String.class);
            assertThat(intFamily.topicName(42)).isEqualTo("tf-int-42");

            TopicFamily<Long, String> longFamily = varde.topicFamily("tf-long", Long.class, String.class);
            assertThat(longFamily.topicName(99L)).isEqualTo("tf-long-99");

            TopicFamily<Region, String> enumFamily = varde.topicFamily("tf-region", Region.class, String.class);
            assertThat(enumFamily.topicName(Region.NORTH)).isEqualTo("tf-region-NORTH");

            // Custom key type requires .keyCodec(...)
            TopicFamily<TenantKey, String> missingCodec = varde.topicFamily("tf-tenant", TenantKey.class, String.class);
            assertThatThrownBy(() -> missingCodec.at(new TenantKey("acme")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("keyCodec");

            missingCodec.keyCodec(TenantKey::code, TenantKey::new).keys(new TenantKey("acme"));
            assertThat(missingCodec.topicName(new TenantKey("acme"))).isEqualTo("tf-tenant-acme");
            assertThat(missingCodec.activeKeyStrings()).containsExactly("acme");

            // Invalid topic names are rejected
            TopicFamily<String, String> badName = varde.topicFamily("tf-bad", String.class, String.class)
                .naming(k -> "invalid name with spaces " + k);
            assertThatThrownBy(() -> badName.topicName("x"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid topic name");
        }
    }

    @Test
    void handleBatchAndPipelineWithTopicScopeChainingAcrossYearlyFamilies() throws Exception {
        try (Varde varde = newEngine()) {
            varde.start();

            TopicFamily<Year, String> beregneTopics = varde.yearlyTopic("tf-beregne", String.class)
                .options(fastOptions())
                .keys(Year.of(2025), Year.of(2026));

            KeyTopicFamily<Year> reberegneTopics = varde.yearlyKeyTopic("tf-reberegne")
                .options(fastOptions())
                .keys(Year.of(2025), Year.of(2026));

            TopicFamily<Integer, String> batchFamily = varde.topicFamily("tf-batch", Integer.class, String.class)
                .options(fastOptions())
                .keys(1, 2);

            Map<Year, List<String>> chainedTasks = new ConcurrentHashMap<>();
            Map<Year, Long> parentIds = new ConcurrentHashMap<>();
            Map<Year, Long> rootIds = new ConcurrentHashMap<>();
            CountDownLatch chainedDone = new CountDownLatch(2);

            Map<Integer, List<String>> batchedPayloads = new ConcurrentHashMap<>();
            CountDownLatch batchDone = new CountDownLatch(2);

            try (VardeBinding binding = VardeBinding.of(
                beregneTopics.handlePipeline((year, p) -> p
                    .withEach(Mode.PARALLEL, Steps.each((task, _) -> {
                        // ScopedValue TopicScope is active inside withEach: stages atomically with lineage
                        reberegneTopics.at(year).push(task.identifier());
                        return Decision.success();
                    }))),
                reberegneTopics.handle((year, task) -> {
                    chainedTasks.computeIfAbsent(year, _ -> new CopyOnWriteArrayList<>()).add(task.identifier());
                    if (task.parentId() != null) {
                        parentIds.put(year, task.parentId());
                    }
                    if (task.rootId() != null) {
                        rootIds.put(year, task.rootId());
                    }
                    chainedDone.countDown();
                    return Decision.success();
                }),
                batchFamily.handleBatch((shard, tasks) -> {
                    Map<Long, Decision> decisions = new LinkedHashMap<>();
                    for (Task<String> task : tasks) {
                        batchedPayloads.computeIfAbsent(shard, _ -> new CopyOnWriteArrayList<>())
                            .add(task.payload() != null ? task.payload() : "");
                        decisions.put(task.id(), Decision.success());
                        batchDone.countDown();
                    }
                    return decisions;
                })
            )) {
                // Configuring or re-binding an already-bound family is rejected
                assertThatThrownBy(() -> beregneTopics.keys(Year.of(2027)))
                    .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> beregneTopics.handle((y, t) -> Decision.success()))
                    .isInstanceOf(IllegalStateException.class);

                PushResult p2025 = beregneTopics.at(Year.of(2025)).push("part-100", "calc-2025");
                PushResult p2026 = beregneTopics.at(Year.of(2026)).push("part-200", "calc-2026");
                assertThat(p2025).isNotNull();
                assertThat(p2026).isNotNull();

                batchFamily.at(1).push("b1", "shard-1");
                batchFamily.at(2).push("b2", "shard-2");

                assertThat(chainedDone.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(batchDone.await(5, TimeUnit.SECONDS)).isTrue();

                assertThat(chainedTasks.get(Year.of(2025))).containsExactly("part-100");
                assertThat(chainedTasks.get(Year.of(2026))).containsExactly("part-200");
                assertThat(parentIds.get(Year.of(2025))).isEqualTo(p2025.taskId());
                assertThat(rootIds.get(Year.of(2025))).isEqualTo(p2025.taskId());
                assertThat(parentIds.get(Year.of(2026))).isEqualTo(p2026.taskId());
                assertThat(rootIds.get(Year.of(2026))).isEqualTo(p2026.taskId());

                assertThat(batchedPayloads.get(1)).containsExactly("shard-1");
                assertThat(batchedPayloads.get(2)).containsExactly("shard-2");
            }
        }
    }

    @Test
    void runtimeActivateDeactivatePersistsInDbDrainsWorkersAndNotifiesListeners() throws Exception {
        try (Varde varde = newEngine()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;

            KeyTopicFamily<Year> yearly = varde.yearlyKeyTopic("tf-rt-lifecycle")
                .options(TopicOptions.builder()
                    .concurrency(1)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20))
                    .listeningPollInterval(Duration.ofMillis(50))
                    .build())
                .keys(Year.of(2026));

            List<Set<Year>> listenerSnapshots = new CopyOnWriteArrayList<>();
            AutoCloseable subscription = yearly.onActiveKeysChanged(listenerSnapshots::add);

            CountDownLatch inFlight2026 = new CountDownLatch(1);
            CountDownLatch release2026 = new CountDownLatch(1);
            AtomicInteger completed2026 = new AtomicInteger();
            CountDownLatch handled2027 = new CountDownLatch(1);
            AtomicReference<String> received2027 = new AtomicReference<>();

            try (VardeBinding binding = yearly.handleKey((year, id) -> {
                if (year.equals(Year.of(2026))) {
                    inFlight2026.countDown();
                    release2026.await(5, TimeUnit.SECONDS);
                    completed2026.incrementAndGet();
                } else if (year.equals(Year.of(2027))) {
                    received2027.set(id);
                    handled2027.countDown();
                }
                return Decision.success();
            })) {
                assertThat(yearly.activeKeys()).containsExactly(Year.of(2026));
                assertThat(engine.processingTopicNames()).contains("tf-rt-lifecycle-2026");

                // Runtime activate 2027
                assertThat(yearly.activate(Year.of(2027))).isTrue();
                // Idempotent second activate returns false
                assertThat(yearly.activate(Year.of(2027))).isFalse();

                assertThat(yearly.activeKeys()).containsExactlyInAnyOrder(Year.of(2026), Year.of(2027));
                assertThat(yearly.activeKeyStrings()).containsExactlyInAnyOrder("2026", "2027");
                assertThat(engine.processingTopicNames()).contains("tf-rt-lifecycle-2027");

                yearly.at(Year.of(2027)).push("part-2027");
                assertThat(handled2027.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(received2027.get()).isEqualTo("part-2027");

                // Push slow task on 2026, then deactivate 2026 while in flight to verify graceful drain
                yearly.at(Year.of(2026)).push("part-2026-slow");
                assertThat(inFlight2026.await(5, TimeUnit.SECONDS)).isTrue();

                CountDownLatch deactivateDone = new CountDownLatch(1);
                Thread deactivator = Thread.ofVirtual().start(() -> {
                    assertThat(yearly.deactivate(Year.of(2026), Duration.ofSeconds(5))).isTrue();
                    deactivateDone.countDown();
                });

                release2026.countDown();
                assertThat(deactivateDone.await(5, TimeUnit.SECONDS)).isTrue();
                deactivator.join(2000);

                // Idempotent second deactivate returns false
                assertThat(yearly.deactivate(Year.of(2026))).isFalse();

                assertThat(completed2026.get()).isEqualTo(1);
                assertThat(yearly.activeKeys()).containsExactly(Year.of(2027));
                assertThat(engine.registeredTopicNames()).doesNotContain("tf-rt-lifecycle-2026");
                assertThat(engine.processingTopicNames()).doesNotContain("tf-rt-lifecycle-2026");

                // Verify DB persistence in varde.topic_family_key
                try (Connection conn = dataSource.getConnection()) {
                    assertThat(TopicFamilySync.listActiveKeys(conn, "tf-rt-lifecycle"))
                        .containsExactly("2027");
                }

                // Verify listener received both transitions, then stops after close()
                assertThat(listenerSnapshots).hasSize(2);
                assertThat(listenerSnapshots.get(0)).containsExactlyInAnyOrder(Year.of(2026), Year.of(2027));
                assertThat(listenerSnapshots.get(1)).containsExactly(Year.of(2027));

                subscription.close();
                yearly.activate(Year.of(2028));
                assertThat(listenerSnapshots).hasSize(2);
            }

            // Closing VardeBinding unmounts all family topics locally WITHOUT deactivating them in DB
            assertThat(engine.registeredTopicNames())
                .doesNotContain("tf-rt-lifecycle-2027", "tf-rt-lifecycle-2028");
            try (Connection conn = dataSource.getConnection()) {
                assertThat(TopicFamilySync.listActiveKeys(conn, "tf-rt-lifecycle"))
                    .containsExactlyInAnyOrder("2027", "2028");
            }
        }
    }

    @Test
    void bindingBeforeStartReconcilesPersistedKeysAndRespectsPriorDeactivation() throws Exception {
        String familyName = "tf-prestart-reconcile";

        // First node activates 2026 & 2027, then deactivates 2026
        try (Varde first = newEngine()) {
            first.start();
            KeyTopicFamily<Year> f1 = first.yearlyKeyTopic(familyName).keys(Year.of(2026));
            try (VardeBinding _ = f1.handleKey((y, id) -> Decision.success())) {
                f1.activate(Year.of(2027));
                f1.deactivate(Year.of(2026));
            }
        }

        // Second node configures static key 2026 and binds BEFORE start():
        // on start(), it must mount 2027 from DB and keep 2026 deactivated!
        try (Varde second = newEngine()) {
            VardeEngine engine = (VardeEngine) second;
            KeyTopicFamily<Year> f2 = second.yearlyKeyTopic(familyName)
                .options(fastOptions())
                .keys(Year.of(2026));

            CountDownLatch handled2027 = new CountDownLatch(1);
            try (VardeBinding _ = f2.handleKey((year, id) -> {
                if (year.equals(Year.of(2027))) {
                    handled2027.countDown();
                }
                return Decision.success();
            })) {
                second.start();

                awaitTrue(() -> f2.activeKeys().equals(Set.of(Year.of(2027))));
                assertThat(engine.processingTopicNames())
                    .contains(familyName + "-2027")
                    .doesNotContain(familyName + "-2026");

                f2.at(Year.of(2027)).push("after-restart");
                assertThat(handled2027.await(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void multiNodeClusterSyncActivatesAndDeactivatesAcrossPeers() throws Exception {
        String familyName = "tf-cluster-sync";

        try (Varde nodeA = Varde.builder(dataSource)
                 .nodeName("node-a")
                 .heartbeatInterval(Duration.ofMillis(100))
                 .nodeLease(Duration.ofSeconds(5))
                 .build();
             Varde nodeB = Varde.builder(dataSource)
                 .nodeName("node-b")
                 .heartbeatInterval(Duration.ofMillis(100))
                 .nodeLease(Duration.ofSeconds(5))
                 .build()) {
            nodeA.start();
            nodeB.start();

            VardeEngine engineA = (VardeEngine) nodeA;
            VardeEngine engineB = (VardeEngine) nodeB;
            awaitTrue(engineA::isListening);
            awaitTrue(engineB::isListening);

            // Node A is producer/controller only (no handler bound); Node B processes the family
            KeyTopicFamily<Year> familyA = nodeA.yearlyKeyTopic(familyName);
            KeyTopicFamily<Year> familyB = nodeB.yearlyKeyTopic(familyName)
                .options(TopicOptions.builder()
                    .pollInterval(Duration.ofSeconds(30))
                    .listeningPollInterval(Duration.ofSeconds(30))
                    .build());

            List<Set<Year>> nodeBChanges = new CopyOnWriteArrayList<>();
            AutoCloseable subB = familyB.onActiveKeysChanged(nodeBChanges::add);

            CountDownLatch handledOnB = new CountDownLatch(1);
            AtomicReference<String> receivedOnB = new AtomicReference<>();

            try (VardeBinding _ = familyB.handleKey((year, id) -> {
                if (year.equals(Year.of(2027))) {
                    receivedOnB.set(id);
                    handledOnB.countDown();
                }
                return Decision.success();
            })) {
                assertThat(familyB.activeKeys()).isEmpty();
                assertThat(engineB.processingTopicNames()).doesNotContain(familyName + "-2027");

                // Activate 2027 on node A -> node B mounts via NOTIFY and processes tasks
                assertThat(familyA.activate(Year.of(2027))).isTrue();
                awaitTrue(() -> familyB.activeKeys().contains(Year.of(2027)));
                assertThat(engineB.processingTopicNames()).contains(familyName + "-2027");

                familyA.at(Year.of(2027)).push("cluster-part-1");
                assertThat(handledOnB.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(receivedOnB.get()).isEqualTo("cluster-part-1");

                // Deactivate 2027 on node A -> node B drains & unmounts via NOTIFY
                assertThat(familyA.deactivate(Year.of(2027))).isTrue();
                awaitTrue(() -> familyB.activeKeys().isEmpty());
                assertThat(engineB.processingTopicNames()).doesNotContain(familyName + "-2027");
                assertThat(nodeBChanges).containsExactly(Set.of(Year.of(2027)), Set.of());
            } finally {
                subB.close();
            }
        }
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
