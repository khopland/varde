package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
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
 * Regression tests for {@code topic/realign.sql}: preserving live {@code lane_slot} invariants without
 * {@code run_queue_lane_uq} collisions, avoiding READ COMMITTED EvalPlanQual corruption when updates commit
 * between snapshot and lock, and paging housekeeper batches by {@code task_id}.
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
            try {
                long deadId = varde.push(topic, "dead-key", "v").taskId();
                long liveId = varde.push(topic, "live-key", "v").taskId();
                assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (System.nanoTime() < deadline && varde.admin().topic(topic).deadLetters(10).isEmpty()) {
                    Thread.onSpinWait();
                }
                assertThat(varde.admin().topic(topic).deadLetters(10)).extracting(d -> d.taskId()).containsExactly(deadId);

                // Paced revive creates a scheduled (stage=2, claims=0) task with lane_slot = -copy_id
                var revived = varde.admin().tasks(TaskSelector.builder(topic).limit(10).build())
                    .revive(VardeAdmin.ReviveOptions.atRate(1.0)
                        .withStartAt(Instant.now().plus(Duration.ofHours(1))));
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

                // Running SINGULAR task keeps lane_slot = 0, paced revived dead letter keeps lane_slot = -task_id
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
    }

    /**
     * When a running task's {@code lane_key} changes during realign (e.g. FAIR -> SINGULAR after a stale push),
     * it must not keep {@code lane_slot = 0} (or a positive FAIR cap slot) because another running task may already
     * own that slot under the target {@code lane_key}.
     */
    @Test
    void realignDoesNotCollideOnLaneUniqueIndexWhenRunningTaskChangesLaneKey() throws Exception {
        TopicRef<String> fairToSingular = TopicRef.of("realign-f2s-uq", String.class);
        TopicRef<String> singularToFair = TopicRef.of("realign-s2f-uq", String.class);
        try (Varde varde = Varde.builder(ds).nodeName("realign-uq").migrateSchema(false).listenNotifications(false)
            .producerOnly()
            .producerTopic(fairToSingular, o -> o.ordering(Ordering.SINGULAR).settingsVersion(0))
            .producerTopic(singularToFair, o -> o.ordering(Ordering.FAIR).maxConcurrencyPerKey(2).settingsVersion(0))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;

            // 1) FAIR -> SINGULAR: stale running task has lane_key='tenant-a', slot=0; aligned task has lane_key='k2', slot=0
            long staleF2s = varde.push(TaskDraft.of(fairToSingular, "k2", "v1")).taskId();
            long alignedF2s = varde.push(TaskDraft.of(fairToSingular, "k2", "v2")).taskId();
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.executeUpdate("UPDATE varde.run_queue SET node_id = 10, claims = 1, stage = 1, lane_key = 'tenant-a', lane_slot = 0 "
                    + "WHERE task_id = " + staleF2s);
                st.executeUpdate("UPDATE varde.run_queue SET node_id = 10, claims = 1, stage = 1, lane_key = 'k2', lane_slot = 0 "
                    + "WHERE task_id = " + alignedF2s);
                st.executeUpdate("UPDATE varde.topic SET realigned_at = now() WHERE name = '" + fairToSingular.name() + "'");
            }
            try (Connection conn = ds.getConnection()) {
                engine.topicStore.realign(conn);
            }
            assertThat(queryNullableString("SELECT lane_key FROM varde.run_queue WHERE task_id = " + staleF2s)).isEqualTo("k2");
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + staleF2s)).isEqualTo(-staleF2s);
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + alignedF2s)).isEqualTo(0L);

            // 2) SINGULAR -> FAIR with cap: stale running task has lane_key='k1', slot=1; aligned task has lane_key='tenant-a', slot=1
            long staleS2f = varde.push(TaskDraft.builder(singularToFair, "k1").payload("v1").fairnessKey("tenant-a").build()).taskId();
            long alignedS2f = varde.push(TaskDraft.builder(singularToFair, "k2").payload("v2").fairnessKey("tenant-a").build()).taskId();
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.executeUpdate("UPDATE varde.run_queue SET node_id = 10, claims = 1, stage = 1, lane_key = 'k1', lane_slot = 1 "
                    + "WHERE task_id = " + staleS2f);
                st.executeUpdate("UPDATE varde.run_queue SET node_id = 10, claims = 1, stage = 1, lane_key = 'tenant-a', lane_slot = 1 "
                    + "WHERE task_id = " + alignedS2f);
                st.executeUpdate("UPDATE varde.topic SET realigned_at = now() WHERE name = '" + singularToFair.name() + "'");
            }
            try (Connection conn = ds.getConnection()) {
                engine.topicStore.realign(conn);
            }
            assertThat(queryNullableString("SELECT lane_key FROM varde.run_queue WHERE task_id = " + staleS2f)).isEqualTo("tenant-a");
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + staleS2f)).isEqualTo(-staleS2f);
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + alignedS2f)).isEqualTo(1L);

            // 3) Toggling replaceable on FAIR with cap keeps aligned positive lane_slot intact
            try (Connection conn = ds.getConnection()) {
                engine.topicStore.ensure(conn, singularToFair.name(),
                    TopicOptions.builder().ordering(Ordering.FAIR).maxConcurrencyPerKey(2).replaceable(true).settingsVersion(1).build());
            }
            assertThat(queryNullableLong("SELECT lane_slot FROM varde.run_queue WHERE task_id = " + alignedS2f)).isEqualTo(1L);
            assertThat(queryBoolean("SELECT replaceable FROM varde.run_queue WHERE task_id = " + alignedS2f)).isTrue();
        }
    }

    /**
     * Forces a real READ COMMITTED EvalPlanQual recheck: realign takes its statement snapshot while row 2 is running
     * ({@code node_id = 999}), blocks on row 1's lock, and while blocked row 2 commits a transition back to ready
     * ({@code node_id = NULL, stage = 0, lane_slot = NULL}). Realign must see row 2's committed ready state rather
     * than overwriting it with stale {@code stage = 1, lane_slot = -task_id}.
     */
    @Test
    void realignDoesNotCorruptRowCommittedBetweenSnapshotAndLock() throws Exception {
        TopicRef<String> topic = TopicRef.of("realign-epq", String.class);
        try (Varde varde = Varde.builder(ds).nodeName("realign-epq").migrateSchema(false).listenNotifications(false)
            .producerOnly()
            .producerTopic(topic, o -> o.ordering(Ordering.FIFO).replaceable(false).settingsVersion(0))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;

            long blockerId = varde.push(TaskDraft.of(topic, "blocker", "v1")).taskId();
            long racingId = varde.push(TaskDraft.of(topic, "racing", "v2")).taskId();
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.executeUpdate("UPDATE varde.run_queue SET node_id = 999, claims = 1 WHERE task_id = " + racingId);
                st.executeUpdate("UPDATE varde.topic SET settings = settings || '{\"ordering\":\"SINGULAR\",\"replaceable\":\"true\"}', "
                    + "settings_version = 1, realigned_at = now() WHERE name = '" + topic.name() + "'");
            }

            try (Connection blockerConn = ds.getConnection(); ExecutorService pool = Executors.newSingleThreadExecutor()) {
                blockerConn.setAutoCommit(false);
                try (PreparedStatement ps = blockerConn.prepareStatement(
                    "SELECT task_id FROM varde.run_queue WHERE task_id = ? FOR UPDATE")) {
                    ps.setLong(1, blockerId);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertThat(rs.next()).isTrue();
                    }
                }

                // Start plain FOR UPDATE realign: it takes its snapshot (seeing racingId with node_id=999), then blocks on blockerId
                Future<?> realignFuture = pool.submit(() -> {
                    try (Connection conn = ds.getConnection()) {
                        engine.topicStore.realign(conn);
                    }
                    return null;
                });

                // Wait until realign is actively blocked waiting for blockerConn's row lock
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (System.nanoTime() < deadline && queryLong(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%realigned_at%'") == 0) {
                    Thread.onSpinWait();
                }
                assertThat(queryLong(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%realigned_at%'"))
                    .isGreaterThanOrEqualTo(1L);

                // Commit racingId back to ready while realign's snapshot is already open
                try (Connection settler = ds.getConnection(); Statement st = settler.createStatement()) {
                    st.executeUpdate("UPDATE varde.run_queue SET node_id = NULL, stage = 0, lane_slot = NULL WHERE task_id = " + racingId);
                }

                // Release blockerId so realign proceeds to lock racingId (triggering EPQ re-evaluation)
                blockerConn.commit();
                realignFuture.get(10, TimeUnit.SECONDS);
            }

            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "SELECT node_id, stage, lane_slot, lane_key, replaceable FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, racingId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getObject("node_id")).isNull();
                    assertThat(rs.getShort("stage")).isEqualTo((short) 0);
                    assertThat(rs.getObject("lane_slot")).isNull();
                    assertThat(rs.getString("lane_key")).isEqualTo("racing");
                    assertThat(rs.getBoolean("replaceable")).isTrue();
                }
            }
        }
    }

    @Test
    void realignBatchPagesByTaskIdCursorAndSkipsLockedRows() throws Exception {
        TopicRef<String> topic = TopicRef.of("realign-paging", String.class);
        try (Varde varde = Varde.builder(ds).nodeName("realign-paging").migrateSchema(false).listenNotifications(false)
            .producerOnly()
            .producerTopic(topic, o -> o.ordering(Ordering.FIFO).settingsVersion(0))
            .build()) {
            varde.start();
            VardeEngine engine = (VardeEngine) varde;
            for (int i = 0; i < 5; i++) {
                varde.push(TaskDraft.of(topic, "k-" + i, "v"));
            }
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.executeUpdate("UPDATE varde.topic SET settings = settings || '{\"ordering\":\"SINGULAR\"}', "
                    + "settings_version = 1, realigned_at = now() WHERE name = '" + topic.name() + "'");
            }

            long after = 0L;
            int total = 0;
            int batches = 0;
            try (Connection conn = ds.getConnection()) {
                TopicStore.RealignBatch batch;
                do {
                    batch = engine.topicStore.realignBatch(conn, after, 2);
                    assertThat(batch.lastId()).isGreaterThanOrEqualTo(after);
                    after = batch.lastId();
                    total += batch.updated();
                    batches++;
                } while (batch.updated() == 2);
            }
            assertThat(total).isEqualTo(5);
            assertThat(batches).isEqualTo(3);
            assertThat(queryLong("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id "
                + "WHERE t.name = '" + topic.name() + "' AND q.lane_key IS NULL")).isZero();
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

    @Test
    void aTopicThatIsGoneIsToldInWords() {
        assertThat(TopicStore.driftComparisons(Map.of("mail", TopicOptions.defaults()), List.of()).get("mail"))
            .singleElement().extracting(TopicStore::formatComparison).isEqualTo("topic row missing in DB");
    }
}
