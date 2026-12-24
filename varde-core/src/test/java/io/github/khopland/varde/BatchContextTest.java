package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.engine.SchemaMigrator;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BatchContextTest {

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
        cfg.setMaximumPoolSize(10);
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

    interface LookupProducer {
        String lookup(String key);
    }

    interface AuditConsumer {
        void stage(Task<?> task, String value);
    }

    static final class DualContext implements LookupProducer, AuditConsumer, BatchContext {
        private final Map<String, String> prefetched;
        private final Map<Long, String> staged = new ConcurrentHashMap<>();
        private final List<List<String>> flushedBatches;
        private final List<String> lifecycle;

        DualContext(
            List<? extends Task<?>> tasks,
            List<List<String>> flushedBatches,
            List<String> lifecycle
        ) {
            this.flushedBatches = flushedBatches;
            this.lifecycle = lifecycle;
            this.prefetched = new ConcurrentHashMap<>();
            for (Task<?> t : tasks) {
                prefetched.put(t.identifier(), "prefetched:" + t.identifier());
            }
            lifecycle.add("create:" + tasks.size());
        }

        @Override
        public String lookup(String key) {
            return prefetched.getOrDefault(key, "missing");
        }

        @Override
        public void stage(Task<?> task, String value) {
            staged.put(task.id(), value);
        }

        @Override
        public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
            List<String> ok = new ArrayList<>();
            for (Task<?> t : BatchContext.succeeded(tasks, decisions)) {
                String v = staged.get(t.id());
                if (v != null) {
                    ok.add(v);
                }
            }
            if (!ok.isEmpty()) {
                flushedBatches.add(ok);
            }
            lifecycle.add("apply:" + ok.size());
            return Map.of();
        }

        @Override
        public void close() {
            lifecycle.add("close");
        }
    }

    @VardeName("bc-orders")
    interface BcOrders extends TopicSpec<String> {}
    @VardeName("bc-unscoped")
    interface BcUnscoped extends TopicSpec<String> {}
    @VardeName("bc-override-src")
    interface BcOverrideSrc extends TopicSpec<String> {}
    @VardeName("bc-override-dst")
    interface BcOverrideDst extends TopicSpec<String> {}
    @VardeName("bc-retry")
    interface BcRetry extends TopicSpec<String> {}
    @VardeName("bc-dup")
    interface BcDup extends TopicSpec<String> {}
    @VardeName("bc-oncommit")
    interface BcOnCommit extends TopicSpec<String> {}

    @Test
    void normalTaskHandlerSharesPerBatchContextAndFlushesSucceededOnly() throws Exception {
        List<List<String>> flushed = new CopyOnWriteArrayList<>();
        List<String> lifecycle = new CopyOnWriteArrayList<>();
        CountDownLatch unscopedDone = new CountDownLatch(1);
        List<Boolean> unscopedHadContext = new CopyOnWriteArrayList<>();

        BatchContextRegistration<DualContext> reg = BatchContextRegistration.<DualContext>builder(
                "dual", (topic, tasks) -> new DualContext(tasks, flushed, lifecycle))
            .bind(LookupProducer.class)
            .bind(AuditConsumer.class)
            .topics(BcOrders.class)
            .build();

        class OrdersHandler implements BcOrders, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FIFO).concurrency(4).batchSize(4).pollInterval(Duration.ofMillis(20));
            }
            @Override
            public Decision handle(Task<String> task) {
                String val = TopicScope.requireCurrent().context(LookupProducer.class).lookup(task.identifier());
                task.context(AuditConsumer.class).stage(task, val);
                if ("k-skip".equals(task.identifier())) {
                    return Decision.filtered("not applicable");
                }
                return Decision.success();
            }
        }
        class UnscopedHandler implements BcUnscoped, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.pollInterval(Duration.ofMillis(20));
            }
            @Override
            public Decision handle(Task<String> task) {
                unscopedHadContext.add(task.findContext(AuditConsumer.class).isPresent());
                unscopedDone.countDown();
                return Decision.success();
            }
        }

        Varde engine = Varde.builder(ds)
            .nodeName("bc-normal-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .batchContext(reg)
            .handler(new OrdersHandler())
            .handler(new UnscopedHandler())
            .build();

        engine.start();
        try {
            engine.admin().topic(BcOrders.class).pause();
            engine.pushAll(List.of(
                TaskDraft.of(BcOrders.class, "k-1", "a"),
                TaskDraft.of(BcOrders.class, "k-skip", "b"),
                TaskDraft.of(BcOrders.class, "k-2", "c"),
                TaskDraft.of(BcOrders.class, "k-3", "d")
            ));
            engine.admin().topic(BcOrders.class).resume();
            engine.push(BcUnscoped.class, "u-1", "x");

            assertThat(unscopedDone.await(10, TimeUnit.SECONDS)).isTrue();
            awaitEmpty("bc-orders");
        } finally {
            engine.close();
        }

        // One single batch flush containing only the 3 succeeded tasks (k-skip was filtered out)
        assertThat(flushed).hasSize(1);
        assertThat(flushed.getFirst()).containsExactly("prefetched:k-1", "prefetched:k-2", "prefetched:k-3");
        assertThat(lifecycle).containsExactly("create:4", "apply:3", "close");
        assertThat(unscopedHadContext).containsExactly(false);
    }

    @Test
    void applyOverridesDecisionsAndStagesAtomicDownstreamPushesAndCommitHooks() throws Exception {
        AtomicInteger commitHookCalls = new AtomicInteger();

        interface Stager {
            void mark(Task<?> task);
        }

        final class OverrideContext implements Stager, BatchContext {
            private final Map<Long, Task<?>> marked = new ConcurrentHashMap<>();

            @Override
            public void mark(Task<?> task) {
                marked.put(task.id(), task);
            }

            @Override
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
                Map<Long, Decision> overrides = new java.util.HashMap<>();
                for (Task<?> task : BatchContext.succeeded(tasks, decisions)) {
                    if ("bad".equals(task.identifier())) {
                        overrides.put(task.id(), Decision.deadLetter(new IllegalArgumentException("rejected in flush")));
                    } else if (marked.containsKey(task.id())) {
                        task.onCommit(_ -> commitHookCalls.incrementAndGet());
                        task.push(BcOverrideDst.class, "child-" + task.identifier(), "ok");
                    }
                }
                return overrides;
            }
        }

        class SrcHandler implements BcOverrideSrc, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(2).batchSize(2).pollInterval(Duration.ofMillis(20));
            }
            @Override
            public Decision handle(Task<String> task) {
                task.context(Stager.class).mark(task);
                return Decision.success();
            }
        }

        Varde engine = Varde.builder(ds)
            .nodeName("bc-override-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .batchContext(BatchContextRegistration.of(Stager.class, (t, tasks) -> new OverrideContext()))
            .handler(new SrcHandler())
            .producerTopic(BcOverrideDst.class, _ -> {})
            .build();

        engine.start();
        try {
            engine.admin().topic(BcOverrideSrc.class).pause();
            engine.pushAll(List.of(
                TaskDraft.of(BcOverrideSrc.class, "good", "1"),
                TaskDraft.of(BcOverrideSrc.class, "bad", "2")
            ));
            engine.admin().topic(BcOverrideSrc.class).resume();

            awaitEmpty("bc-override-src");
            assertThat(engine.admin().topic(BcOverrideSrc.class).deadLetters(10))
                .singleElement()
                .extracting(VardeAdmin.DeadLetterTask::identifier)
                .isEqualTo("bad");
            assertThat(commitHookCalls.get()).isEqualTo(1);
            assertThat(queuedCount("bc-override-dst")).isEqualTo(1);
        } finally {
            engine.close();
        }
    }

    @Test
    void applyFailureRetriesBatchAndClosesAllContextsInReverseOrder() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        AtomicInteger attempts = new AtomicInteger();

        interface First {}
        interface Second {}

        final class FirstCtx implements First, BatchContext {
            @Override
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
                events.add("first-apply");
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalStateException("transient downstream outage");
                }
                return Map.of();
            }

            @Override
            public void close() {
                events.add("first-close");
            }
        }

        final class SecondCtx implements Second, BatchContext {
            @Override
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
                events.add("second-apply");
                return Map.of();
            }

            @Override
            public void close() {
                events.add("second-close");
            }
        }

        class RetryHandler implements BcRetry, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(10)).attempts(3).withJitter(0.0));
            }
            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        }

        Varde engine = Varde.builder(ds)
            .nodeName("bc-retry-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .batchContext(BatchContextRegistration.of(First.class, (t, tasks) -> new FirstCtx()))
            .batchContext(BatchContextRegistration.of(Second.class, (t, tasks) -> new SecondCtx()))
            .handler(new RetryHandler())
            .build();

        engine.start();
        try {
            engine.push(BcRetry.class, "r-1", "v");
            awaitEmpty("bc-retry");
        } finally {
            engine.close();
        }

        // Attempt 1: first-apply threw -> second-apply skipped -> closed in reverse (second, first).
        // Attempt 2: both apply -> closed in reverse (second, first).
        assertThat(events).containsExactly(
            "first-apply", "second-close", "first-close",
            "first-apply", "second-apply", "second-close", "first-close"
        );
    }

    @Test
    void duplicateContextTypeBindingForSameTopicFailsFastOnStart() {
        class DupHandler implements BcDup, TopicHandler<String> {
            @Override public Decision handle(Task<String> task) { return Decision.success(); }
        }
        Varde engine = Varde.builder(ds)
            .nodeName("bc-dup-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .batchContext(BatchContextRegistration.of(AuditConsumer.class, (t, tasks) -> new DualContext(tasks, List.of(), new ArrayList<>())))
            .batchContext(BatchContextRegistration.of(AuditConsumer.class, (t, tasks) -> new DualContext(tasks, List.of(), new ArrayList<>())))
            .handler(new DupHandler())
            .build();

        assertThatThrownBy(engine::start)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Duplicate BatchContext binding")
            .hasMessageContaining("AuditConsumer");
        engine.close();
    }

    @Test
    void onCommitRunsOneBatchedJdbcWriteInsideCompletionTransaction() throws Exception {
        try (Connection c = ds.getConnection();
             var st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS public.bc_outbox (ident TEXT PRIMARY KEY)");
            st.execute("TRUNCATE public.bc_outbox");
        }

        AtomicInteger onCommitCalls = new AtomicInteger();

        interface Outbox {
            void stage(Task<?> task, String ident);
        }

        final class JdbcOutboxContext implements Outbox, BatchContext {
            private final Map<Long, String> staged = new ConcurrentHashMap<>();

            @Override
            public void stage(Task<?> task, String ident) {
                staged.put(task.id(), ident);
            }

            @Override
            public CommitHook onCommit(List<? extends Task<?>> succeeded) {
                List<String> rows = new ArrayList<>();
                for (Task<?> task : succeeded) {
                    String ident = staged.get(task.id());
                    if (ident != null) {
                        rows.add(ident);
                    }
                }
                if (rows.isEmpty()) {
                    return null;
                }
                return conn -> {
                    onCommitCalls.incrementAndGet();
                    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO public.bc_outbox (ident) VALUES (?)")) {
                        for (String ident : rows) {
                            ps.setString(1, ident);
                            ps.addBatch();
                        }
                        ps.executeBatch();
                    }
                };
            }
        }

        class OnCommitHandler implements BcOnCommit, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(3).batchSize(3).pollInterval(Duration.ofMillis(20));
            }
            @Override
            public Decision handle(Task<String> task) {
                task.context(Outbox.class).stage(task, task.identifier());
                return "skip".equals(task.identifier()) ? Decision.filtered("ignored") : Decision.success();
            }
        }

        Varde engine = Varde.builder(ds)
            .nodeName("bc-oncommit-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .batchContext(BatchContextRegistration.of(Outbox.class, (t, tasks) -> new JdbcOutboxContext()))
            .handler(new OnCommitHandler())
            .build();

        engine.start();
        try {
            engine.admin().topic(BcOnCommit.class).pause();
            engine.pushAll(List.of(
                TaskDraft.of(BcOnCommit.class, "row-1", "a"),
                TaskDraft.of(BcOnCommit.class, "skip", "b"),
                TaskDraft.of(BcOnCommit.class, "row-2", "c")
            ));
            engine.admin().topic(BcOnCommit.class).resume();
            awaitEmpty("bc-oncommit");
        } finally {
            engine.close();
        }

        List<String> written = new ArrayList<>();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT ident FROM public.bc_outbox ORDER BY ident");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                written.add(rs.getString(1));
            }
        }
        assertThat(onCommitCalls.get()).isEqualTo(1);
        assertThat(written).containsExactly("row-1", "row-2");
    }

    private static void awaitEmpty(String topicName) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (queuedCount(topicName) == 0) {
                return;
            }
            Thread.sleep(20);
        }
        assertThat(queuedCount(topicName)).isZero();
    }

    private static long queuedCount(String topicName) throws Exception {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                 "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = ?")) {
            ps.setString(1, topicName);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }
}
