package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for {@code topic/realign.sql}: preserving live {@code lane_slot} invariants and avoiding
 * READ COMMITTED self-join EvalPlanQual corruption when claims or completions race with realignment.
 */
class TopicRealignTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(8);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @Test
    void realignPreservesRunningSingularSlotAndPacedRevivedDeadLetterSlotWhenReplaceableChanges() throws Exception {
        TopicRef<String> topic = TopicRef.of("realign-preserve", String.class);
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        try (Varde varde = Varde.builder(ds).nodeName("realign-1").migrateSchema(false).listenNotifications(false)
            .topic(topic, o -> o.ordering(Ordering.SINGULAR).replaceable(false).settingsVersion(0)
                .retryPolicy(RetryPolicy.none()).concurrency(2).pollInterval(Duration.ofMillis(20)),
                task -> {
                    if (task.identifier().equals("dead-key")) {
                        return Decision.deadLetter(new IllegalStateException("fail once"));
                    }
                    running.countDown();
                    release.await(10, TimeUnit.SECONDS);
                    return Decision.success();
                })
            .build()) {
            varde.start();

            long deadId = varde.push(topic, "dead-key", "v").taskId();
            long liveId = varde.push(topic, "live-key", "v").taskId();
            assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
            // Wait for dead-key to reach task_outcome as a dead letter
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline && varde.admin().topic(topic).deadLetters(10).isEmpty()) {
                Thread.onSpinWait();
            }
            assertThat(varde.admin().topic(topic).deadLetters(10)).extracting(d -> d.taskId()).containsExactly(deadId);

            // Paced revive creates a scheduled (stage=2, claims=0) task with lane_slot = -copy_id
            var revived = varde.admin().tasks(TaskSelector.builder(topic).limit(10).build())
                .revive(VardeAdmin.ReviveOptions.atRate(1.0)
                    .withStartAt(java.time.Instant.now().plus(Duration.ofHours(1))));
            assertThat(revived.revived()).isEqualTo(1);
            long pacedId = queryLong("SELECT task_id FROM varde.run_queue WHERE identifier = 'dead-key'");
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + pacedId))
                .isEqualTo(-pacedId);
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + liveId))
                .isEqualTo(0L);

            // Toggle replaceable at settingsVersion=1, which triggers topic/realign.sql
            TopicOptions upgraded = TopicOptions.builder()
                .ordering(Ordering.SINGULAR).replaceable(true).settingsVersion(1)
                .retryPolicy(RetryPolicy.none()).concurrency(2).build();
            try (Connection conn = ds.getConnection()) {
                ((VardeEngine) varde).topicStore.ensure(conn, topic.name(), upgraded);
            }

            // Running SINGULAR task must keep lane_slot = 0 (not overwritten with -task_id),
            // and paced revived dead letter must keep lane_slot = -task_id (not cleared to NULL).
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + liveId))
                .isEqualTo(0L);
            assertThat(queryBoolean("SELECT replaceable FROM varde.run_queue WHERE task_id = " + liveId))
                .isTrue();
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + pacedId))
                .isEqualTo(-pacedId);
            assertThat(queryBoolean("SELECT replaceable FROM varde.run_queue WHERE task_id = " + pacedId))
                .isTrue();
        } finally {
            release.countDown();
        }
    }

    @Test
    void realignDoesNotCorruptRowModifiedConcurrentlyUnderReadCommitted() throws Exception {
        TopicRef<String> topic = TopicRef.of("realign-race", String.class);
        try (Varde varde = Varde.builder(ds).nodeName("realign-race").migrateSchema(false).listenNotifications(false)
            .producerOnly()
            .producerTopic(topic, o -> o.ordering(Ordering.FIFO).replaceable(false).settingsVersion(0))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;

            long taskId = varde.push(TaskDraft.of(topic, "race-key", "v")).taskId();
            // Simulate the task being claimed on FIFO (node_id set, stage = 0)
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.executeUpdate("UPDATE varde.run_queue SET node_id = 999, claims = 1 WHERE task_id = " + taskId);
                // Mark topic as upgraded to SINGULAR with recent realigned_at, without running realign yet
                st.executeUpdate("UPDATE varde.topic SET settings = settings || '{\"ordering\":\"SINGULAR\",\"replaceable\":\"true\"}', "
                    + "settings_version = 1, realigned_at = now() WHERE name = '" + topic.name() + "'");
            }

            // Hold a row lock simulating a concurrent worker settling the task back to ready (node_id = NULL, stage = 0)
            CountDownLatch locked = new CountDownLatch(1);
            CountDownLatch realignStarted = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
                Future<?> settler = pool.submit(() -> {
                    try (Connection conn = ds.getConnection()) {
                        conn.setAutoCommit(false);
                        try (PreparedStatement ps = conn.prepareStatement(
                            "SELECT task_id FROM varde.run_queue WHERE task_id = ? FOR UPDATE")) {
                            ps.setLong(1, taskId);
                            try (ResultSet rs = ps.executeQuery()) {
                                assertThat(rs.next()).isTrue();
                            }
                        }
                        locked.countDown();
                        assertThat(realignStarted.await(5, TimeUnit.SECONDS)).isTrue();
                        try (PreparedStatement ps = conn.prepareStatement(
                            "UPDATE varde.run_queue SET node_id = NULL, stage = 0, lane_slot = NULL WHERE task_id = ?")) {
                            ps.setLong(1, taskId);
                            ps.executeUpdate();
                        }
                        conn.commit();
                    }
                    return null;
                });

                assertThat(locked.await(5, TimeUnit.SECONDS)).isTrue();
                // First realign skips the locked row via FOR UPDATE SKIP LOCKED (no wait, no stale EPQ overwrite)
                try (Connection conn = ds.getConnection()) {
                    assertThat(engine.topicStore.realignBatch(conn)).isZero();
                }
                realignStarted.countDown();
                settler.get(10, TimeUnit.SECONDS);
            }

            // Subsequent realign sees the committed ready state: stage must stay 0 and lane_slot NULL
            try (Connection conn = ds.getConnection()) {
                assertThat(engine.topicStore.realignBatch(conn)).isEqualTo(1);
            }
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "SELECT node_id, stage, lane_slot, lane_key, replaceable FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getObject("node_id")).isNull();
                    assertThat(rs.getShort("stage")).isEqualTo((short) 0);
                    assertThat(rs.getObject("lane_slot")).isNull();
                    assertThat(rs.getString("lane_key")).isEqualTo("race-key");
                    assertThat(rs.getBoolean("replaceable")).isTrue();
                }
            }
        }
    }

    @Test
    void realignHandlesAllOrderingTransitionsWithoutErrors() throws Exception {
        TopicRef<String> topic = TopicRef.of("realign-transitions", String.class);
        try (Varde varde = Varde.builder(ds).nodeName("realign-tr").migrateSchema(false).listenNotifications(false)
            .producerOnly()
            .producerTopic(topic, o -> o.ordering(Ordering.FIFO).settingsVersion(0))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            long id1 = varde.push(TaskDraft.of(topic, "k1", "v")).taskId();
            long id2 = varde.push(TaskDraft.builder(topic, "k2").payload("v").fairnessKey("tenant-a").build()).taskId();

            int version = 1;
            for (Ordering next : List.of(Ordering.SINGULAR, Ordering.FAIR, Ordering.FIFO, Ordering.FAIR, Ordering.SINGULAR)) {
                TopicOptions opts = TopicOptions.builder().ordering(next).settingsVersion(version++).build();
                try (Connection conn = ds.getConnection()) {
                    engine.topicStore.ensure(conn, topic.name(), opts);
                }
                String expectedK1 = next == Ordering.FIFO ? null : "k1";
                String expectedK2 = switch (next) {
                    case FIFO -> null;
                    case SINGULAR -> "k2";
                    case FAIR -> "tenant-a";
                };
                assertThat(queryNullableString("SELECT lane_key FROM varde.run_queue WHERE task_id = " + id1)).isEqualTo(expectedK1);
                assertThat(queryNullableString("SELECT lane_key FROM varde.run_queue WHERE task_id = " + id2)).isEqualTo(expectedK2);
            }
        }
    }

    private static long queryLong(String sql) throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static Long queryNullableLong(String sql) throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getObject(1, Long.class);
        }
    }

    private static boolean queryBoolean(String sql) throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getBoolean(1);
        }
    }

    private static String queryNullableString(String sql) throws Exception {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }
}
