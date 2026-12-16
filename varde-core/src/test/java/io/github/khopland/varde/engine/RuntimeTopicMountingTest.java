package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.extension.TopicRuntime;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RuntimeTopicMountingTest {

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

    @Test
    void zeroInitialTopicsStillListensAndWakesRuntimeMountedTopicImmediately() throws Exception {
        TopicRef<String> dynamic = TopicRef.of("rt-zero-initial", String.class);
        CountDownLatch handled = new CountDownLatch(1);
        List<String> payloads = new CopyOnWriteArrayList<>();

        // Start with 0 topics and a huge poll interval so only LISTEN/NOTIFY can deliver fast
        try (Varde varde = Varde.builder(dataSource)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(5))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            awaitTrue(engine::isListening);

            varde.mountTopic(Varde.TopicRegistration.of(
                dynamic,
                TopicOptions.builder()
                    .pollInterval(Duration.ofSeconds(30))
                    .listeningPollInterval(Duration.ofSeconds(30))
                    .build(),
                task -> {
                    payloads.add(task.payload());
                    handled.countDown();
                    return Decision.success();
                }
            ));

            assertThat(engine.registeredTopicNames()).contains(dynamic.name());
            assertThat(engine.processingTopicNames()).contains(dynamic.name());

            varde.push(TaskDraft.of(dynamic, "k1", "wake-now"));
            assertThat(handled.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(payloads).containsExactly("wake-now");
        }
    }

    @Test
    void unmountDrainsSingleTopicGracefullyWithoutAffectingOtherTopics() throws Exception {
        TopicRef<String> drainingTopic = TopicRef.of("rt-drain-target", String.class);
        TopicRef<String> steadyTopic = TopicRef.of("rt-steady-sibling", String.class);

        CountDownLatch inHandler = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        AtomicInteger drainingCompleted = new AtomicInteger();
        AtomicInteger steadyCompleted = new AtomicInteger();

        try (Varde varde = Varde.builder(dataSource)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(5))
            .topic(steadyTopic, TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(), task -> {
                steadyCompleted.incrementAndGet();
                return Decision.success();
            })
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;

            varde.mountTopic(Varde.TopicRegistration.of(
                drainingTopic,
                TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(),
                task -> {
                    inHandler.countDown();
                    releaseHandler.await(5, TimeUnit.SECONDS);
                    drainingCompleted.incrementAndGet();
                    return Decision.success();
                }
            ));

            varde.push(TaskDraft.of(drainingTopic, "d1", "slow-task"));
            assertThat(inHandler.await(3, TimeUnit.SECONDS)).isTrue();

            // Start unmounting on a background thread while the handler is in flight
            CountDownLatch unmountFinished = new CountDownLatch(1);
            Thread unmounter = Thread.ofVirtual().start(() -> {
                assertThat(varde.unmountTopic(drainingTopic, Duration.ofSeconds(5))).isTrue();
                unmountFinished.countDown();
            });

            // Sibling topic continues processing normally while drainingTopic is draining
            varde.push(TaskDraft.of(steadyTopic, "s1", "fast-1"));
            varde.push(TaskDraft.of(steadyTopic, "s2", "fast-2"));
            awaitTrue(() -> steadyCompleted.get() == 2);

            // Release the in-flight task; unmount should finish cleanly after it commits
            releaseHandler.countDown();
            assertThat(unmountFinished.await(5, TimeUnit.SECONDS)).isTrue();
            unmounter.join(2000);

            assertThat(drainingCompleted.get()).isEqualTo(1);
            assertThat(engine.registeredTopicNames()).doesNotContain(drainingTopic.name());
            assertThat(engine.processingTopicNames()).doesNotContain(drainingTopic.name());
            assertThat(varde.unmountTopic(drainingTopic)).isFalse();

            // Subsequent push stays queued because no worker is mounted for drainingTopic
            varde.push(TaskDraft.of(drainingTopic, "d2", "after-unmount"));
            Thread.sleep(150);
            assertThat(drainingCompleted.get()).isEqualTo(1);
            assertThat(varde.admin().stats(drainingTopic).ready()).isEqualTo(1);

            // Remounting picks up the queued task
            CountDownLatch remountedDone = new CountDownLatch(1);
            varde.mountTopic(Varde.TopicRegistration.of(
                drainingTopic,
                TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                task -> {
                    remountedDone.countDown();
                    return Decision.success();
                }
            ));
            assertThat(remountedDone.await(3, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void localWorkerPauseAndResumeIsolatesSingleTopic() throws Exception {
        TopicRef<String> paused = TopicRef.of("rt-local-pause", String.class);
        TopicRef<String> active = TopicRef.of("rt-local-active", String.class);
        AtomicInteger pausedCount = new AtomicInteger();
        AtomicInteger activeCount = new AtomicInteger();

        try (Varde varde = Varde.builder(dataSource)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(5))
            .topic(paused, TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(), _ -> {
                pausedCount.incrementAndGet();
                return Decision.success();
            })
            .topic(active, TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(), _ -> {
                activeCount.incrementAndGet();
                return Decision.success();
            })
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;

            assertThat(engine.pauseWorker(paused.name())).isTrue();
            assertThat(engine.isWorkerPaused(paused.name())).isTrue();

            varde.push(TaskDraft.of(paused, "p1", "hold"));
            varde.push(TaskDraft.of(active, "a1", "go"));
            awaitTrue(() -> activeCount.get() == 1);
            Thread.sleep(120);
            assertThat(pausedCount.get()).isZero();

            assertThat(engine.resumeWorker(paused.name())).isTrue();
            assertThat(engine.isWorkerPaused(paused.name())).isFalse();
            awaitTrue(() -> pausedCount.get() == 1);
        }
    }

    @Test
    void extensionLifecycleHooksRunInOrderForRuntimeMountedAndUnmountedTopics() throws Exception {
        TopicRef<String> dynamic = TopicRef.of("rt-ext-topic", String.class);
        List<String> events = new CopyOnWriteArrayList<>();
        AtomicReference<ExtensionContext> capturedCtx = new AtomicReference<>();
        AtomicInteger intercepted = new AtomicInteger();

        TopicExtension ext1 = new TopicExtension() {
            @Override
            public String name() {
                return "ext-1";
            }

            @Override
            public void onStart(ExtensionContext context) {
                capturedCtx.set(context);
            }

            @Override
            public void onTopicMounted(TopicRuntime topic) {
                events.add("mount:ext-1:" + topic.name() + ":" + topic.hasWorker());
            }

            @Override
            public void onTopicUnmounted(TopicRuntime topic) {
                events.add("unmount:ext-1:" + topic.name() + ":" + topic.hasWorker());
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (task, next) -> {
                    intercepted.incrementAndGet();
                    return next.proceed();
                };
            }
        };

        TopicExtension ext2 = new TopicExtension() {
            @Override
            public String name() {
                return "ext-2";
            }

            @Override
            public void onTopicMounted(TopicRuntime topic) {
                events.add("mount:ext-2:" + topic.name() + ":" + topic.hasWorker());
            }

            @Override
            public void onTopicUnmounted(TopicRuntime topic) {
                events.add("unmount:ext-2:" + topic.name() + ":" + topic.hasWorker());
            }
        };

        try (Varde varde = Varde.builder(dataSource)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(5))
            .extension(ext1)
            .extension(ext2)
            .build()) {
            varde.start();
            assertThat(capturedCtx.get().workerTopics()).doesNotContainKey(dynamic.name());

            CountDownLatch handled = new CountDownLatch(1);
            varde.mountTopic(Varde.TopicRegistration.of(
                dynamic,
                TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                _ -> {
                    handled.countDown();
                    return Decision.success();
                }
            ));

            assertThat(capturedCtx.get().workerTopics()).containsKey(dynamic.name());
            varde.push(TaskDraft.of(dynamic, "e1", "payload"));
            assertThat(handled.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(intercepted.get()).isEqualTo(1);

            assertThat(varde.unmountTopic(dynamic)).isTrue();
            assertThat(capturedCtx.get().workerTopics()).doesNotContainKey(dynamic.name());

            assertThat(events).containsExactly(
                "mount:ext-1:rt-ext-topic:true",
                "mount:ext-2:rt-ext-topic:true",
                "unmount:ext-2:rt-ext-topic:true",
                "unmount:ext-1:rt-ext-topic:true"
            );
        }
    }

    @Test
    void topicFamilySyncPersistsKeysAndDeliversCrossNodeNotifications() throws Exception {
        // Payload codec round-trip with colons, commas, and unicode
        String encoded = TopicFamilySync.encode(42L, TopicFamilySync.Action.ACTIVATE, "tenant:feed", "org:no:æøå,1");
        TopicFamilySync.Notification decoded = TopicFamilySync.decode(encoded);
        assertThat(decoded).isEqualTo(new TopicFamilySync.Notification(
            42L, TopicFamilySync.Action.ACTIVATE, "tenant:feed", "org:no:æøå,1"));
        assertThat(TopicFamilySync.decode("malformed")).isNull();

        try (Varde nodeA = Varde.builder(dataSource)
                .nodeName("family-a")
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(5))
                .build();
             Varde nodeB = Varde.builder(dataSource)
                .nodeName("family-b")
                .migrateSchema(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(5))
                .build()) {
            nodeA.start();
            nodeB.start();
            VardeEngine engineA = (VardeEngine) nodeA;
            VardeEngine engineB = (VardeEngine) nodeB;
            awaitTrue(engineA::isListening);
            awaitTrue(engineB::isListening);

            List<TopicFamilySync.Notification> receivedByB = new CopyOnWriteArrayList<>();
            List<TopicFamilySync.Notification> receivedByA = new CopyOnWriteArrayList<>();
            engineB.addFamilyListener(receivedByB::add);
            engineA.addFamilyListener(receivedByA::add);

            try (Connection conn = dataSource.getConnection()) {
                assertThat(TopicFamilySync.activate(conn, "orders", "tenant-1")).isTrue();
                assertThat(TopicFamilySync.activate(conn, "orders", "tenant-1")).isFalse();
                assertThat(TopicFamilySync.activate(conn, "orders", "tenant-2")).isTrue();
                assertThat(TopicFamilySync.listActiveKeys(conn, "orders")).containsExactly("tenant-1", "tenant-2");
                assertThat(TopicFamilySync.listAllActiveKeys(conn)).containsEntry("orders", Set.of("tenant-1", "tenant-2"));

                assertThat(TopicFamilySync.deactivate(conn, "orders", "tenant-1")).isTrue();
                assertThat(TopicFamilySync.deactivate(conn, "orders", "tenant-1")).isFalse();
                assertThat(TopicFamilySync.listActiveKeys(conn, "orders")).containsExactly("tenant-2");
            }

            engineA.notifyFamilyChange(TopicFamilySync.Action.ACTIVATE, "orders", "tenant-2");
            engineA.notifyFamilyChange(TopicFamilySync.Action.DEACTIVATE, "orders", "tenant-1");

            awaitTrue(() -> receivedByB.size() == 2);
            assertThat(receivedByB).extracting(
                TopicFamilySync.Notification::action,
                TopicFamilySync.Notification::familyName,
                TopicFamilySync.Notification::keyValue
            ).containsExactly(
                org.assertj.core.groups.Tuple.tuple(TopicFamilySync.Action.ACTIVATE, "orders", "tenant-2"),
                org.assertj.core.groups.Tuple.tuple(TopicFamilySync.Action.DEACTIVATE, "orders", "tenant-1")
            );
            // Origin node ignores its own echo
            assertThat(receivedByA).isEmpty();
        }
    }

    @Test
    void topicIdSmallintOverflowReportsClearBoundedError() throws Exception {
        String isolatedSchema = "varde_id_limit_test";
        SchemaMigrator.migrate(dataSource, SqlSchema.of(isolatedSchema));
        try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
            st.execute("SELECT setval('" + isolatedSchema + ".topic_id_seq', " + Short.MAX_VALUE + ", true)");
        }

        try (Varde varde = Varde.builder(dataSource)
            .schema(isolatedSchema)
            .migrateSchema(false)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(5))
            .build()) {
            varde.start();
            TopicRef<String> overflow = TopicRef.of("overflow-topic", String.class);
            assertThatThrownBy(() -> varde.mountTopic(Varde.TopicRegistration.of(overflow, _ -> Decision.success())))
                .isInstanceOf(VardeException.class)
                .hasStackTraceContaining("32767");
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
