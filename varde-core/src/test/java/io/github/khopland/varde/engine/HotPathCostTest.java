package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Round trips of completions and health probes, deadlines without a timer per batch, and what a running batch retains. */
class HotPathCostTest {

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

    // -----------------------------------------------------------------------
    // Round trips
    // -----------------------------------------------------------------------

    @Test
    void completionsOfATopicThatRecordsSuccessesSkipTheLeanStatementOnceThatIsKnown() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        JdbcProbe probe = new JdbcProbe();
        try (Connection raw = ds.getConnection()) {
            Connection conn = probe.wrap(raw);
            TopicOptions recording = TopicOptions.builder().ordering(Ordering.FIFO).succeededRetentionDays(7).build();
            short topic = protocol.ensureTopic(conn, "cost-hint", recording);
            long node = protocol.registerNode(conn, "cost-hint", Duration.ofSeconds(60));
            push(protocol, conn, topic, "a", "b", "c", "d");
            List<ClaimedRow> rows = protocol.claim(conn, topic, node, 4, 0);
            assertThat(rows).hasSize(4);

            probe.reset();
            PostgresProtocol fresh = PostgresProtocol.create(() -> Duration.ZERO);
            assertThat(complete(fresh, conn, node, topic, rows.get(0))).isEqualTo(1);
            assertThat(probe.executions).as("finds out with the lean statement").hasValue(2);
            probe.reset();
            assertThat(complete(fresh, conn, node, topic, rows.get(1))).isEqualTo(1);
            assertThat(probe.executions).as("knows").hasValue(1);

            // The hint never decides what is written, and is corrected when the retention changes
            exec(conn, "UPDATE varde.topic SET succeeded_retention_days = 0 WHERE id = " + topic);
            assertThat(complete(fresh, conn, node, topic, rows.get(2))).isEqualTo(1);
            assertThat(fresh.recordSucceededHint(topic)).isFalse();
            probe.reset();
            assertThat(complete(fresh, conn, node, topic, rows.get(3))).isEqualTo(1);
            assertThat(probe.executions).hasValue(1);

            for (int i = 0; i < 4; i++) {
                assertThat(query(conn, "SELECT count(*) FROM varde.run_queue WHERE task_id = " + rows.get(i).taskId())).isZero();
                assertThat(query(conn, "SELECT count(*) FROM varde.task_outcome WHERE task_id = " + rows.get(i).taskId()))
                    .as("outcome of task %d", i).isEqualTo(i < 2 ? 1 : 0);
            }
        }
    }

    private static int complete(PostgresProtocol protocol, Connection conn, long node, short topic, ClaimedRow row)
            throws SQLException {
        return protocol.completeBatch(conn, node, topic, new long[] { row.taskId() }, new int[] { row.claimToken() });
    }

    @Test
    void healthProbeNeedsNoTransaction() {
        JdbcProbe probe = new JdbcProbe();
        try (Varde varde = Varde.builder(probe.wrap(ds)).heartbeatDataSource(ds).nodeName("cost-health").migrateSchema(false)
            .listenNotifications(false).processingEnabled(false)
            .internalTopic(InternalTopic.producerOnly("cost-health", TypeRef.of(String.class), TopicOptions.defaults()))
            .build()) {
            varde.start();
            probe.reset();
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
            assertThat(probe.executions).hasValue(1);
            assertThat(probe.commits).hasValue(0);
        }
    }

    // -----------------------------------------------------------------------
    // Deadlines
    // -----------------------------------------------------------------------

    /** 300 ms has a timer of its own; 2.2 s is noticed by the sweep. */
    @ParameterizedTest
    @ValueSource(longs = { 300, 2_200 })
    void handlerIsInterruptedOnceWhenItsDeadlinePasses(long deadlineMillis) throws Exception {
        String topic = "cost-deadline-" + deadlineMillis;
        AtomicInteger interrupts = new AtomicInteger();
        AtomicReference<Duration> after = new AtomicReference<>();
        AtomicInteger timers = new AtomicInteger(-1);
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        TopicOptions options = options(1, Duration.ofMillis(deadlineMillis));
        try (Varde varde = engine(topic, options, task -> {
            long start = System.nanoTime();
            timers.set(((java.util.concurrent.ScheduledThreadPoolExecutor) ref.get().deadlineScheduler).getQueue().size());
            long until = start + TimeUnit.MILLISECONDS.toNanos(deadlineMillis + 900);
            while (System.nanoTime() < until) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    interrupts.incrementAndGet();
                    after.compareAndSet(null, Duration.ofNanos(System.nanoTime() - start));
                }
            }
            done.countDown();
            return Decision.success();
        })) {
            ref.set((VardeEngine) varde);
            seed(topic, options, "k");
            varde.start();
            assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
        }
        // Several sweeps passed after the deadline, yet a handler cleaning up is not interrupted again
        assertThat(interrupts).hasValue(1);
        assertThat(after.get()).isBetween(Duration.ofMillis(deadlineMillis - 50), Duration.ofMillis(deadlineMillis + 800));
        if (deadlineMillis > 2_000) {
            assertThat(timers.get()).as("only the periodic sweep").isLessThanOrEqualTo(1);
        }
    }

    // -----------------------------------------------------------------------
    // Memory
    // -----------------------------------------------------------------------

    @Test
    void runningTaskDoesNotKeepTheEncodedPayloadNextToTheDecodedOne() throws Exception {
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        AtomicReference<String> decoded = new AtomicReference<>();
        AtomicBoolean retained = new AtomicBoolean(true);
        TopicOptions options = options(2, Duration.ofSeconds(30));
        CountDownLatch done = new CountDownLatch(2);
        try (Varde varde = engine("cost-payload", options, task -> {
            ActiveTaskHandle<?> handle = ref.get().activeTasks.get(task.id());
            decoded.set(task.payload());
            retained.set(handle.row.payload() != null);
            done.countDown();
            return Decision.success();
        })) {
            ref.set((VardeEngine) varde);
            seed("cost-payload", options, "a", "b");
            varde.start();
            assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(decoded.get()).isEqualTo("value");
        assertThat(retained).isFalse();
    }

    @Test
    void finishedTasksOfASplitBatchAreReleasedWhileTheirStragglerRuns() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch straggling = new CountDownLatch(1);
        List<WeakReference<Object>> payloads = new java.util.concurrent.CopyOnWriteArrayList<>();
        TopicOptions options = options(3, Duration.ofMinutes(5));
        try (Varde varde = engine("cost-split", options, task -> {
            if (task.identifier().equals("slow")) {
                straggling.countDown();
                release.await();
                return Decision.success();
            }
            payloads.add(new WeakReference<>(task.payload()));
            return Decision.success("a detail that is kept with the decision");
        })) {
            seed("cost-split", options, "slow", "quick-1", "quick-2");
            varde.start();
            try {
                assertThat(straggling.await(20, TimeUnit.SECONDS)).isTrue();
                await(() -> payloads.size() == 2);
                await(() -> {
                    System.gc();
                    return payloads.stream().allMatch(p -> p.get() == null);
                });
            } finally {
                release.countDown();
            }
        }
        try (Connection conn = ds.getConnection()) {
            assertThat(query(conn, "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id"
                + " WHERE t.name = 'cost-split'")).isZero();
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static Varde engine(String topic, TopicOptions options, io.github.khopland.varde.TaskHandler<String> handler) {
        return Varde.builder(ds).nodeName(topic).migrateSchema(false).listenNotifications(false)
            .internalTopic(InternalTopic.of(topic, String.class, options, handler)).build();
    }

    private static TopicOptions options(int batch, Duration deadline) {
        return TopicOptions.builder().ordering(Ordering.FIFO).concurrency(batch).batchSize(batch)
            .batchDeadline(deadline).pollInterval(Duration.ofMillis(20)).build();
    }

    /** Pushes before the engine starts, so its first claim takes all of them. */
    private static void seed(String topic, TopicOptions options, String... keys) throws SQLException {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            push(protocol, conn, protocol.ensureTopic(conn, topic, options), keys);
        }
    }

    private static void push(PostgresProtocol protocol, Connection conn, short topic, String... keys) throws SQLException {
        List<EncodedPush> items = new ArrayList<>();
        for (String key : keys) {
            items.add(new EncodedPush(key, "text", "value".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                Insertion.APPEND, (short) 0, null, null, null, null, null, null, null));
        }
        protocol.pushBatch(conn, topic, items);
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static long query(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition was not met in time").isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
