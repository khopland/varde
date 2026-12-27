package io.github.khopland.varde.engine;


import io.github.khopland.varde.TopicRef;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.SchemaMigrator;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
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
            .listenNotifications(false);
    }

    private static TopicOptions fast() {
        return TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build();
    }

    private static final ThreadLocal<String> TENANT = new ThreadLocal<>();

    static final TopicRef<String> PI_PARENT = TopicRef.of("pi-parent", String.class);
    static final TopicRef<String> PI_EARLY = TopicRef.of("pi-early", String.class);
    static final TopicRef<String> PI_CHILD = TopicRef.of("pi-child", String.class);
    static final TopicRef<String> PI_REJECT = TopicRef.of("pi-reject", String.class);
    static final TopicRef<String> PI_CHILD_REJECT_PARENT = TopicRef.of("pi-child-reject-parent", String.class);
    static final TopicRef<String> PI_CHILD_REJECT_CHILD = TopicRef.of("pi-child-reject-child", String.class);
    static final TopicRef<String> PI_ORDER = TopicRef.of("pi-order", String.class);
    static final TopicRef<String> PI_ORDER_OTHER = TopicRef.of("pi-order-other", String.class);
    static final TopicRef<String> PI_FOREIGN = TopicRef.of("pi-foreign", String.class);
    static final TopicRef<String> PI_PUSH_ONLY_LIFECYCLE = TopicRef.of("pi-push-only-lifecycle", String.class);

    @Test
    void stampsHeadersOnProducerAndChildPushesWithLineageContext() {
        List<PushInterceptor.PushContext> contexts = new CopyOnWriteArrayList<>();
        Map<String, Map<String, String>> seenHeaders = new ConcurrentHashMap<>();

        PushInterceptor stampTenant = (draft, ctx) -> {
            contexts.add(ctx);
            String tenant = TENANT.get();
            return tenant == null ? draft : draft.toBuilder().header("tenant", tenant).build();
        };
        class ParentHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PI_PARENT; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> t) {
                seenHeaders.put(t.identifier(), t.headers());
                TENANT.set(t.headers().get("tenant"));
                try {
                    t.push(PI_CHILD, "c-" + t.identifier(), "y");
                } finally {
                    TENANT.remove();
                }
                return Decision.success();
            }
        }
        class ChildHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PI_CHILD; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> t) {
                seenHeaders.put(t.identifier(), t.headers());
                return Decision.success();
            }
        }
        try (Varde varde = builder("pi-stamp-node")
            .extension(extension("tenant", stampTenant))
            .handler(new ParentHandler())
            .handler(new ChildHandler())
            .build()) {
            varde.start();
            TENANT.set("acme");
            long parentId;
            try {
                parentId = varde.push(TaskDraft.builder(PI_PARENT, "p1").payload("x").header("keep", "me").build()).taskId();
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
    void aPushBeforeTheStartDoesNotHideTheTopicsOptions() {
        List<String> asked = new CopyOnWriteArrayList<>();
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "options";
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                asked.add(options == null ? "no options" : "concurrency " + options.concurrency());
                return (draft, _) -> draft;
            }
        };
        try (Varde varde = builder("pi-early-node").processingEnabled(false)
            .extension(extension)
            .topic(PI_EARLY, options -> options.concurrency(3), _ -> Decision.success())
            .build()) {
            varde.push(PI_EARLY, "before", "x");
            varde.start();
            varde.push(PI_EARLY, "after", "x");
            varde.push(PI_EARLY, "after-2", "x");
        }
        assertThat(asked).containsExactly("no options", "concurrency 3");
    }

    @Test
    void rejectingOneDraftRejectsTheWholePushAndInsertsNothing() throws Exception {
        PushInterceptor validate = (draft, ctx) -> {
            if (draft.identifier().startsWith("bad")) {
                throw new IllegalArgumentException("rejected " + draft.identifier());
            }
            return draft;
        };
        class RejectHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PI_REJECT; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> t) { return Decision.success(); }
        }
        try (Varde varde = builder("pi-reject-node").processingEnabled(false)
            .extension(extension("validate", validate))
            .handler(new RejectHandler())
            .build()) {
            varde.start();
            assertThatThrownBy(() -> varde.pushAll(List.of(
                TaskDraft.of(PI_REJECT, "ok-1", "x"),
                TaskDraft.of(PI_REJECT, "bad-1", "x"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("rejected bad-1");
            assertThat(countTasks("pi-reject")).isZero();

            try (Connection conn = ds.getConnection()) {
                assertThatThrownBy(() -> varde.on(conn).push(TaskDraft.of(PI_REJECT, "bad-2", "x")))
                    .isInstanceOf(IllegalArgumentException.class);
            }
            varde.push(PI_REJECT, "ok-2", "x");
            assertThat(countTasks("pi-reject")).isEqualTo(1);
        }
    }

    @Test
    void childRejectionThrowsInsideTheHandler() {
        List<Throwable> caught = new CopyOnWriteArrayList<>();
        PushInterceptor quota = (draft, ctx) -> {
            if (ctx.isChild()) {
                throw new IllegalStateException("child quota exceeded");
            }
            return draft;
        };
        class ParentHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PI_CHILD_REJECT_PARENT; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> t) {
                try {
                    t.push(PI_CHILD_REJECT_CHILD, "c", "y");
                } catch (IllegalStateException e) {
                    caught.add(e);
                }
                return Decision.success();
            }
        }
        class ChildHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PI_CHILD_REJECT_CHILD; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> t) { return Decision.success(); }
        }
        try (Varde varde = builder("pi-child-reject-node")
            .extension(extension("quota", quota))
            .handler(new ParentHandler())
            .handler(new ChildHandler())
            .build()) {
            varde.start();
            long id = varde.push(PI_CHILD_REJECT_PARENT, "p", "x").taskId();
            await(() -> varde.admin().find(id).isEmpty());
            assertThat(caught).singleElement().extracting(Throwable::getMessage).isEqualTo("child quota exceeded");
            assertThat(varde.admin().topic(PI_CHILD_REJECT_CHILD).stats())
                .satisfies(s -> assertThat(s.ready() + s.active() + s.scheduled()).isZero());
        }
    }

    @Test
    void interceptorsRunInRegistrationOrderAndMayNotChangeTheTopic() {
        class OrderHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PI_ORDER; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> t) { return Decision.success(); }
        }
        try (Varde varde = builder("pi-order-node").processingEnabled(false)
            .extension(extension("first", (d, c) -> d.toBuilder().header("trail", "a").build()))
            .extension(extension("second", (d, c) ->
                d.toBuilder().header("trail", d.headers().get("trail") + "b").dedupKey("dk-" + d.identifier()).build()))
            .handler(new OrderHandler())
            .build()) {
            varde.start();
            varde.push(PI_ORDER, "k", "x");
            assertThat(varde.push(PI_ORDER, "k", "x").status().name()).isEqualTo("DEDUPLICATED");
        }

        try (Varde varde = builder("pi-retarget-node").processingEnabled(false)
            .extension(extension("retarget", (d, c) -> TaskDraft.of(PI_ORDER_OTHER, d.identifier(), "x")))
            .handler(new OrderHandler())
            .build()) {
            varde.start();
            assertThatThrownBy(() -> varde.push(PI_ORDER, "k2", "x"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not change");
        }
    }

    @Test
    void unregisteredTopicsAreInterceptedWithNullOptions() {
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
            varde.push(PI_FOREIGN, "k", "x");
            varde.push(PI_FOREIGN, "k2", "x");
            assertThat(optionsWereNull).containsExactly(Map.entry("pi-foreign", true));
        }
    }

    @Test
    void pushOnlyNodesStartAndCloseExtensionsAroundTheirPushInterceptors() throws Exception {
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

            long id = varde.push(PI_PUSH_ONLY_LIFECYCLE, "k", "x").taskId();
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT headers->>'stamp' FROM varde.run_queue WHERE task_id = ?")) {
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
