package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class PushInterceptorTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(8);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    /** An extension whose push interceptor is the given lambda, for every topic. */
    private static TopicExtension extension(String name, PushInterceptor interceptor) {
        return new TopicExtension() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                return interceptor;
            }
        };
    }

    private static Varde.Builder builder(String node) {
        return Varde.builder(ds)
            .nodeName(node)
            .migrateSchema(false)
            .managePartitions(false)
            .listenNotifications(false);
    }

    private static TopicOptions fast() {
        return TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build();
    }

    private static final ThreadLocal<String> TENANT = new ThreadLocal<>();

    @Test
    void stampsHeadersOnProducerAndChildPushesWithLineageContext() {
        TopicRef<String> parent = TopicRef.of("pi-parent", String.class);
        TopicRef<String> child = TopicRef.of("pi-child", String.class);
        List<PushInterceptor.PushContext> contexts = new CopyOnWriteArrayList<>();
        Map<String, Map<String, String>> seenHeaders = new ConcurrentHashMap<>();

        PushInterceptor stampTenant = (draft, ctx) -> {
            contexts.add(ctx);
            String tenant = TENANT.get();
            return tenant == null ? draft : draft.toBuilder().header("tenant", tenant).build();
        };
        try (Varde varde = builder("pi-stamp-node")
            .extension(extension("tenant", stampTenant))
            .topic(parent, fast(), t -> {
                seenHeaders.put(t.identifier(), t.headers());
                // Handlers propagate the tenant they run for, as an MDC-style filter would
                TENANT.set(t.headers().get("tenant"));
                try {
                    t.push(child, "c-" + t.identifier(), "y");
                } finally {
                    TENANT.remove();
                }
                return Decision.success();
            })
            .topic(child, fast(), t -> {
                seenHeaders.put(t.identifier(), t.headers());
                return Decision.success();
            })
            .build()) {
            varde.start();
            TENANT.set("acme");
            long parentId;
            try {
                parentId = varde.push(TaskDraft.builder(parent, "p1").payload("x").header("keep", "me").build()).taskId();
            } finally {
                TENANT.remove();
            }

            await(() -> seenHeaders.containsKey("c-p1"));
            assertThat(seenHeaders.get("p1")).containsEntry("tenant", "acme").containsEntry("keep", "me");
            assertThat(seenHeaders.get("c-p1")).containsEntry("tenant", "acme");

            assertThat(contexts).filteredOn(c -> !c.isChild()).isNotEmpty();
            assertThat(contexts).filteredOn(PushInterceptor.PushContext::isChild)
                .singleElement()
                .satisfies(c -> {
                    assertThat(c.parentId()).isEqualTo(parentId);
                    assertThat(c.rootId()).isEqualTo(parentId);
                });
        }
    }

    @Test
    void rejectingOneDraftRejectsTheWholePushAndInsertsNothing() throws Exception {
        TopicRef<String> topic = TopicRef.of("pi-reject", String.class);
        PushInterceptor validate = (draft, ctx) -> {
            if (draft.identifier().startsWith("bad")) {
                throw new IllegalArgumentException("rejected " + draft.identifier());
            }
            return draft;
        };
        try (Varde varde = builder("pi-reject-node").processingEnabled(false)
            .extension(extension("validate", validate))
            .topic(topic, fast(), t -> Decision.success())
            .build()) {
            varde.start();
            assertThatThrownBy(() -> varde.pushAll(List.of(
                TaskDraft.of(topic, "ok-1", "x"),
                TaskDraft.of(topic, "bad-1", "x"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("rejected bad-1");
            assertThat(countTasks(topic.name())).isZero();

            // Same through an explicit connection
            try (Connection conn = ds.getConnection()) {
                assertThatThrownBy(() -> varde.on(conn).push(TaskDraft.of(topic, "bad-2", "x")))
                    .isInstanceOf(IllegalArgumentException.class);
            }
            varde.push(TaskDraft.of(topic, "ok-2", "x"));
            assertThat(countTasks(topic.name())).isEqualTo(1);
        }
    }

    @Test
    void childRejectionThrowsInsideTheHandler() {
        TopicRef<String> parent = TopicRef.of("pi-child-reject-parent", String.class);
        TopicRef<String> child = TopicRef.of("pi-child-reject-child", String.class);
        List<Throwable> caught = new CopyOnWriteArrayList<>();
        PushInterceptor quota = (draft, ctx) -> {
            if (ctx.isChild()) {
                throw new IllegalStateException("child quota exceeded");
            }
            return draft;
        };
        try (Varde varde = builder("pi-child-reject-node")
            .extension(extension("quota", quota))
            .topic(parent, fast(), t -> {
                try {
                    t.push(child, "c", "y");
                } catch (IllegalStateException e) {
                    caught.add(e);
                }
                return Decision.success();
            })
            .topic(child, fast(), t -> Decision.success())
            .build()) {
            varde.start();
            long id = varde.push(TaskDraft.of(parent, "p", "x")).taskId();
            await(() -> varde.admin().find(id).map(s -> s.state().equals("succeeded")).orElse(false));
            assertThat(caught).singleElement().extracting(Throwable::getMessage).isEqualTo("child quota exceeded");
            assertThat(varde.admin().stats(child)).satisfies(s -> assertThat(s.ready() + s.active() + s.scheduled()).isZero());
        }
    }

    @Test
    void interceptorsRunInRegistrationOrderAndMayNotChangeTheTopic() {
        TopicRef<String> topic = TopicRef.of("pi-order", String.class);
        TopicRef<String> other = TopicRef.of("pi-order-other", String.class);
        try (Varde varde = builder("pi-order-node").processingEnabled(false)
            .extension(extension("first", (d, c) -> d.toBuilder().header("trail", "a").build()))
            .extension(extension("second", (d, c) ->
                d.toBuilder().header("trail", d.headers().get("trail") + "b").dedupKey("dk-" + d.identifier()).build()))
            .topic(topic, fast(), t -> Decision.success())
            .build()) {
            varde.start();
            varde.push(TaskDraft.of(topic, "k", "x"));
            // The dedup key set by the second interceptor deduplicates a second push of the same identifier
            assertThat(varde.push(TaskDraft.of(topic, "k", "x")).status().name()).isEqualTo("DEDUPLICATED");
        }

        try (Varde varde = builder("pi-retarget-node").processingEnabled(false)
            .extension(extension("retarget", (d, c) -> TaskDraft.of(other, d.identifier(), "x")))
            .topic(topic, fast(), t -> Decision.success())
            .build()) {
            varde.start();
            assertThatThrownBy(() -> varde.push(TaskDraft.of(topic, "k2", "x")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not change");
        }
    }

    @Test
    void unregisteredTopicsAreInterceptedWithNullOptions() {
        TopicRef<String> foreign = TopicRef.of("pi-foreign", String.class);
        Map<String, Boolean> optionsWereNull = new ConcurrentHashMap<>();
        TopicExtension ext = new TopicExtension() {
            @Override
            public String name() {
                return "probe";
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                optionsWereNull.put(topic, options == null);
                return (d, c) -> d;
            }
        };
        try (Varde varde = builder("pi-foreign-node").processingEnabled(false).extension(ext).build()) {
            varde.start();
            varde.push(TaskDraft.of(foreign, "k", "x"));
            varde.push(TaskDraft.of(foreign, "k2", "x"));
            assertThat(optionsWereNull).containsExactly(Map.entry("pi-foreign", true));
        }
    }

    @Test
    void pushOnlyNodesStartAndCloseExtensionsAroundTheirPushInterceptors() throws Exception {
        TopicRef<String> topic = TopicRef.of("pi-push-only-lifecycle", String.class);
        List<String> events = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable ExtensionContext> started = new AtomicReference<>();
        TopicExtension ext = new TopicExtension() {
            private volatile String stamp = "unset";

            @Override
            public String name() {
                return "stamper";
            }

            @Override
            public void onStart(ExtensionContext context) {
                started.set(context);
                stamp = "node-" + context.nodeId();
                events.add("start");
            }

            @Override
            public void onClose() {
                events.add("close");
            }

            @Override
            public PushInterceptor pushInterceptor(String t, @Nullable TopicOptions options) {
                return (draft, ctx) -> draft.toBuilder().header("stamp", stamp).build();
            }

            @Override
            public Map<String, String> diagnostics() {
                return Map.of("stamp", stamp);
            }
        };

        try (Varde varde = builder("pi-push-only-lifecycle").processingEnabled(false).extension(ext).build()) {
            varde.start();

            ExtensionContext ctx = started.get();
            assertThat(ctx).isNotNull();
            assertThat(ctx.nodeId()).isZero();
            assertThat(ctx.workerTopics()).isEmpty();
            assertThat(ctx.admin()).isNotNull();

            long id = varde.push(TaskDraft.of(topic, "k", "x")).taskId();
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT headers->>'stamp' FROM varde.task_body WHERE id = ?")) {
                ps.setLong(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getString(1)).isEqualTo("node-0");
                }
            }
            assertThat(varde.health().extensionDiagnostics()).containsEntry("stamper", Map.of("stamp", "node-0"));
            assertThat(events).containsExactly("start");
        }
        assertThat(events).containsExactly("start", "close");
    }

    @Test
    void pushBatchInterceptsChildrenAndCallbacksAcrossAllPushPaths() throws Exception {
        TopicRef<String> parent = TopicRef.of("pi-batch-parent", String.class);
        TopicRef<String> child = TopicRef.of("pi-batch-child", String.class);
        TopicRef<String> cb = TopicRef.of("pi-batch-cb", String.class);

        Map<String, String> seenTags = new ConcurrentHashMap<>();
        AtomicInteger cbInterceptions = new AtomicInteger();
        PushInterceptor tagger = (draft, ctx) -> {
            if (draft.topic().name().equals(cb.name())) {
                cbInterceptions.incrementAndGet();
            }
            return draft.toBuilder().header("intercepted", ctx.isChild() ? "child" : "producer").build();
        };

        try (Varde varde = builder("pi-batch-node")
            .extension(extension("tagger", tagger))
            .topic(parent, fast(), t -> {
                t.pushBatch(BatchDraft.builder()
                    .add(TaskDraft.of(child, "from-handler", "x"))
                    .onFinished(TaskDraft.of(cb, "cb-handler", "y"))
                    .build());
                return Decision.success();
            })
            .topic(child, fast(), t -> {
                seenTags.put(t.identifier(), t.headers().getOrDefault("intercepted", "missing"));
                return Decision.success();
            })
            .topic(cb, fast(), t -> {
                seenTags.put(t.identifier(), t.headers().getOrDefault("intercepted", "missing"));
                return Decision.success();
            })
            .build()) {
            varde.start();

            // 1. Producer varde.pushBatch with shared onFinished callback (must be intercepted once, not 4x)
            varde.pushBatch(BatchDraft.builder()
                .add(TaskDraft.of(child, "from-producer", "x"))
                .onFinished(TaskDraft.of(cb, "cb-producer", "y"))
                .build());
            assertThat(cbInterceptions.get()).isEqualTo(1);

            // 2. Explicit connection varde.on(conn).pushBatch
            try (Connection conn = ds.getConnection()) {
                varde.on(conn).pushBatch(BatchDraft.builder()
                    .add(TaskDraft.of(child, "from-conn", "x"))
                    .onCompleted(TaskDraft.of(cb, "cb-conn", "y"))
                    .build());
            }

            // 3. Handler task.pushBatch
            varde.push(TaskDraft.of(parent, "p1", "x"));

            await(() -> seenTags.size() == 6);
            assertThat(seenTags).containsEntry("from-producer", "producer")
                .containsEntry("cb-producer", "producer")
                .containsEntry("from-conn", "producer")
                .containsEntry("cb-conn", "producer")
                .containsEntry("from-handler", "child")
                .containsEntry("cb-handler", "child");
        }
    }

    private static long countTasks(String topicName) throws Exception {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = ?")) {
            ps.setString(1, topicName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within 15s");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}
