package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Focused regression tests for lean-core v2 behaviors:
 * <ul>
 *   <li>3-array {@code push_lean_batch} UNNEST ordering, NULL empty JSON columns, and full-path fallback</li>
 *   <li>plain {@code task_outcome} retention pruning across outcome types via {@code purgeExpiredOutcomesOnce}</li>
 *   <li>cancel-only-on-active invariant across {@code later}, dead-node recovery, and {@code unregisterNode}</li>
 *   <li>opt-in {@code synchronous_commit = off} (engine default, per-topic override, no pool/caller leak)</li>
 * </ul>
 */
class LeanCoreV2Test {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "on")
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

    @Test
    void pushLeanBatchPreservesOrderStoresNullEmptyJsonAndFallsBackForRichDrafts() throws Exception {
        List<String> executedSql = new CopyOnWriteArrayList<>();
        DataSource recording = recordingDataSource(ds, executedSql);
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);

        try (Connection conn = recording.getConnection()) {
            short topicId = protocol.ensureTopic(conn, "lean-unnest", TopicOptions.defaults());
            long nodeId = protocol.registerNode(conn, "lean-unnest-node", Duration.ofSeconds(60));

            // 1) Pure lean batch: same content_type, empty headers/system_meta, no delay/priority/ttl/expiry/lineage
            executedSql.clear();
            List<EncodedPush> leanItems = List.of(
                leanItem("k-1", "p-1"),
                leanItem("k-2", "p-2"),
                leanItem("k-3", "p-3")
            );
            List<PushResult> leanRes = protocol.pushBatch(conn, topicId, leanItems);
            assertThat(leanRes).hasSize(3);
            assertThat(leanRes.get(0).taskId()).isLessThan(leanRes.get(1).taskId());
            assertThat(leanRes.get(1).taskId()).isLessThan(leanRes.get(2).taskId());
            assertThat(executedSql).anyMatch(sql -> sql.contains(TaskPusher.SQL_PUSH_LEAN_BATCH.stripTrailing()));
            assertThat(executedSql).noneMatch(sql -> sql.contains(TaskPusher.SQL_PUSH_SIMPLE_BATCH.stripTrailing()));

            // Verify headers and system_meta are stored as SQL NULL and claim decodes them as empty maps
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT identifier, headers IS NULL, system_meta IS NULL FROM varde.run_queue WHERE topic_id = ? ORDER BY task_id")) {
                ps.setShort(1, topicId);
                try (ResultSet rs = ps.executeQuery()) {
                    for (int i = 1; i <= 3; i++) {
                        assertThat(rs.next()).isTrue();
                        assertThat(rs.getString(1)).isEqualTo("k-" + i);
                        assertThat(rs.getBoolean(2)).isTrue();
                        assertThat(rs.getBoolean(3)).isTrue();
                    }
                    assertThat(rs.next()).isFalse();
                }
            }
            List<ClaimedRow> claimed = protocol.claim(conn, topicId, nodeId, 10, 0);
            assertThat(claimed).extracting(ClaimedRow::identifier).containsExactly("k-1", "k-2", "k-3");
            assertThat(claimed).allSatisfy(row -> {
                assertThat(row.headers()).isEmpty();
                assertThat(row.systemMeta()).isEmpty();
            });

            // 2) Rich batch (headers + priority) must fall back to full UNNEST push_simple_batch
            executedSql.clear();
            List<EncodedPush> richItems = List.of(
                new EncodedPush("r-1", "text", "a".getBytes(StandardCharsets.UTF_8), "{\"trace\":\"1\"}", "{}",
                    false, (short) 5, null, null, null, null, null),
                new EncodedPush("r-2", "text", "b".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                    false, (short) 0, null, null, null, null, null)
            );
            List<PushResult> richRes = protocol.pushBatch(conn, topicId, richItems);
            assertThat(richRes).hasSize(2);
            assertThat(executedSql).anyMatch(sql -> sql.contains(TaskPusher.SQL_PUSH_SIMPLE_BATCH.stripTrailing()));
            assertThat(executedSql).noneMatch(sql -> sql.contains(TaskPusher.SQL_PUSH_LEAN_BATCH.stripTrailing()));

            List<ClaimedRow> richClaimed = protocol.claim(conn, topicId, nodeId, 10, 0);
            assertThat(richClaimed).extracting(ClaimedRow::identifier).containsExactly("r-1", "r-2");
            assertThat(richClaimed.getFirst().headers()).containsEntry("trace", "1");
            assertThat(richClaimed.get(1).headers()).isEmpty();
        }
    }

    @VardeName("plain-outcome-purge")
    interface PlainOutcomePurge extends TopicSpec<String> {}
    @VardeName("sync-off-inherited")
    interface SyncOffInherited extends TopicSpec<String> {}
    @VardeName("sync-on-override")
    interface SyncOnOverride extends TopicSpec<String> {}

    @Test
    void plainTaskOutcomePurgeDeletesExpiredRowsPerOutcomeWithoutPartitions() throws Exception {
        AtomicReference<Duration> clockOffset = new AtomicReference<>(Duration.ZERO);
        CountDownLatch handled = new CountDownLatch(2);

        class PurgeHandler implements PlainOutcomePurge, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.pollInterval(Duration.ofMillis(20))
                    .retention(Retention.defaults()
                        .withSucceeded(Duration.ofDays(1))
                        .withFiltered(Duration.ofDays(5)));
            }
            @Override
            public Decision handle(Task<String> task) {
                handled.countDown();
                return task.identifier().equals("ok") ? Decision.success() : Decision.filtered("skip");
            }
        }

        Varde engine = Varde.builder(ds)
            .migrateSchema(false)
            .listenNotifications(false)
            .clockOffsetSupplier(clockOffset::get)
            .handler(new PurgeHandler())
            .build();
        VardeEngine vardeEngine = (VardeEngine) engine;
        engine.start();
        try {
            long okId = engine.push(TaskDraft.of(PlainOutcomePurge.class, "ok", "v1")).taskId();
            long fltId = engine.push(TaskDraft.of(PlainOutcomePurge.class, "flt", "v2")).taskId();
            assertThat(handled.await(5, TimeUnit.SECONDS)).isTrue();
            awaitTrue(() -> outcomeExists(okId) && outcomeExists(fltId));

            // Advance 2 days: succeeded (1d) expires, filtered (5d) stays
            clockOffset.set(Duration.ofDays(2));
            assertThat(vardeEngine.purgeExpiredOutcomesOnce()).isGreaterThanOrEqualTo(1);
            assertThat(outcomeExists(okId)).isFalse();
            assertThat(outcomeExists(fltId)).isTrue();

            // Advance 6 days: filtered (5d) also expires
            clockOffset.set(Duration.ofDays(6));
            assertThat(vardeEngine.purgeExpiredOutcomesOnce()).isGreaterThanOrEqualTo(1);
            assertThat(outcomeExists(fltId)).isFalse();
        } finally {
            engine.close();
        }
    }

    @Test
    void cancelOnlyOnActiveInvariantHoldsAcrossLaterDeadNodeRecoveryAndNodeUnregister() throws Exception {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short topicId = protocol.ensureTopic(conn, "cancel-active-only", TopicOptions.defaults());
            long nodeA = protocol.registerNode(conn, "cancel-node-a", Duration.ofSeconds(60));
            long nodeB = protocol.registerNode(conn, "cancel-node-b", Duration.ofSeconds(60));

            List<PushResult> pushed = protocol.pushBatch(conn, topicId, List.of(
                leanItem("later-cancelled", "1"),
                leanItem("later-normal", "2"),
                leanItem("dead-cancelled", "3"),
                leanItem("dead-normal", "4"),
                leanItem("unreg-cancelled", "5"),
                leanItem("unreg-normal", "6")
            ));
            long laterCancelId = pushed.get(0).taskId();
            long laterNormalId = pushed.get(1).taskId();
            long deadCancelId = pushed.get(2).taskId();
            long deadNormalId = pushed.get(3).taskId();
            long unregCancelId = pushed.get(4).taskId();
            long unregNormalId = pushed.get(5).taskId();

            List<ClaimedRow> claimedA = protocol.claim(conn, topicId, nodeA, 4, 0);
            assertThat(claimedA).hasSize(4);
            List<ClaimedRow> claimedB = protocol.claim(conn, topicId, nodeB, 2, 0);
            assertThat(claimedB).hasSize(2);

            // Request cancellation on one task from each pair while active
            assertThat(protocol.cancelTasks(conn, new long[] { laterCancelId, deadCancelId, unregCancelId }).affected())
                .isEqualTo(3);

            // 1) laterBatch: cancelled active row finishes as CANCELLED, normal active row moves to state=2
            int laterAffected = protocol.laterBatch(
                conn, nodeA,
                new long[] { laterCancelId, laterNormalId },
                new int[] { claimedA.get(0).claimToken(), claimedA.get(1).claimToken() },
                new long[] { 60_000L, 60_000L });
            assertThat(laterAffected).isEqualTo(2);
            assertThat(outcomeCodeOf(conn, laterCancelId)).isEqualTo((short) 2);
            assertThat(queueStateAndCancel(conn, laterNormalId)).containsExactly((short) 2, null);

            // 2) Dead-node requeue: cancelled active row finishes as CANCELLED, normal active row returns to state=0
            exec(conn, "UPDATE varde.node SET expires_at = now() - interval '10 seconds' WHERE id = " + nodeA);
            PostgresProtocol.HousekeepResult sweep = protocol.promoteAndExpire(conn, 100);
            assertThat(sweep.requeued()).isGreaterThanOrEqualTo(1);
            assertThat(outcomeCodeOf(conn, deadCancelId)).isEqualTo((short) 2);
            assertThat(queueStateAndCancel(conn, deadNormalId)).containsExactly((short) 0, null);

            // 3) unregisterNode: cancelled active row finishes as CANCELLED, normal active row returns to state=0
            int unregRequeued = protocol.unregisterNode(conn, nodeB);
            assertThat(unregRequeued).isEqualTo(1);
            assertThat(outcomeCodeOf(conn, unregCancelId)).isEqualTo((short) 2);
            assertThat(queueStateAndCancel(conn, unregNormalId)).containsExactly((short) 0, null);

            // Global invariant: zero non-active rows have cancel_requested_at IS NOT NULL
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT count(*) FROM varde.run_queue WHERE topic_id = ? AND state <> 1 AND cancel_requested_at IS NOT NULL")) {
                ps.setShort(1, topicId);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isZero();
                }
            }
        }
    }

    @Test
    void synchronousCommitOffAppliesPerEngineAndTopicWithoutLeakingToPoolOrCallerTx() throws Exception {
        List<String> executedSql = new CopyOnWriteArrayList<>();
        // Use a single-connection pool so any leaked session-level setting would immediately show up!
        HikariConfig singleCfg = new HikariConfig();
        singleCfg.setJdbcUrl(ds.getJdbcUrl());
        singleCfg.setUsername(ds.getUsername());
        singleCfg.setPassword(ds.getPassword());
        singleCfg.setMaximumPoolSize(1);

        try (HikariDataSource singlePool = new HikariDataSource(singleCfg)) {
            DataSource recording = recordingDataSource(singlePool, executedSql);

            CountDownLatch done = new CountDownLatch(2);
            class AsyncHandler implements SyncOffInherited, TopicHandler<String> {
                @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
                @Override public Decision handle(Task<String> task) { done.countDown(); return Decision.success(); }
            }
            class SyncOverrideHandler implements SyncOnOverride, TopicHandler<String> {
                @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)).synchronousCommit(true); }
                @Override public Decision handle(Task<String> task) { done.countDown(); return Decision.success(); }
            }
            Varde engine = Varde.builder(recording)
                .migrateSchema(false)
                .listenNotifications(false)
                .synchronousCommit(false)
                .handler(new AsyncHandler())
                .handler(new SyncOverrideHandler())
                .build();
            engine.start();
            try {
                // 1) Engine-wide synchronousCommit(false): autocommit push prepends set_config('synchronous_commit', 'off', true)
                executedSql.clear();
                engine.push(TaskDraft.of(SyncOffInherited.class, "a-1", "v1"));
                assertThat(executedSql).anyMatch(sql -> sql.contains("set_config('synchronous_commit', 'off', true)"));

                // Pooled connection must NOT retain synchronous_commit = off after the async push!
                assertThat(sessionSyncCommit(singlePool)).isEqualTo("on");

                // 2) Per-topic synchronousCommit(true) override: push must NOT apply synchronous_commit = off
                executedSql.clear();
                engine.push(TaskDraft.of(SyncOnOverride.class, "s-1", "v2"));
                assertThat(executedSql)
                    .filteredOn(sql -> sql.contains("INSERT INTO varde.run_queue"))
                    .isNotEmpty()
                    .noneMatch(sql -> sql.contains("synchronous_commit") && sql.contains("off"));

                // Wait for both tasks to complete
                assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(sessionSyncCommit(singlePool)).isEqualTo("on");

                // 3) Caller-owned transaction: Varde must NOT mutate caller's synchronous_commit setting
                executedSql.clear();
                try (Connection callerConn = recording.getConnection()) {
                    callerConn.setAutoCommit(false);
                    try {
                        engine.on(callerConn).push(TaskDraft.of(SyncOffInherited.class, "caller-1", "v3"));
                        try (Statement st = callerConn.createStatement();
                             ResultSet rs = st.executeQuery("SELECT current_setting('synchronous_commit')")) {
                            assertThat(rs.next()).isTrue();
                            assertThat(rs.getString(1)).isEqualTo("on");
                        }
                        callerConn.commit();
                    } catch (Throwable t) {
                        callerConn.rollback();
                        throw t;
                    } finally {
                        callerConn.setAutoCommit(true);
                    }
                }
                assertThat(executedSql)
                    .filteredOn(sql -> sql.contains("INSERT INTO varde.run_queue"))
                    .isNotEmpty()
                    .noneMatch(sql -> sql.contains("synchronous_commit") && sql.contains("off"));
            } finally {
                engine.close();
            }
        }
    }

    private static EncodedPush leanItem(String identifier, String body) {
        return new EncodedPush(
            identifier, "text", body.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            false, (short) 0, null, null, null, null, null);
    }

    private static boolean outcomeExists(long taskId) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static short outcomeCodeOf(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT outcome FROM varde.task_outcome WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    private static List<Object> queueStateAndCancel(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT state, cancel_requested_at FROM varde.run_queue WHERE task_id = ?")) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                List<Object> out = new ArrayList<>(2);
                out.add(rs.getShort(1));
                out.add(rs.getTimestamp(2));
                return out;
            }
        }
    }

    private static String sessionSyncCommit(DataSource source) throws SQLException {
        try (Connection conn = source.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT current_setting('synchronous_commit')")) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static void awaitTrue(SqlCheck check) throws Exception {
        Instant deadline = Instant.now().plusSeconds(5);
        while (Instant.now().isBefore(deadline)) {
            if (check.test()) {
                return;
            }
            Thread.sleep(20);
        }
        assertThat(check.test()).isTrue();
    }

    @FunctionalInterface
    private interface SqlCheck {
        boolean test() throws Exception;
    }

    private static DataSource recordingDataSource(DataSource delegate, List<String> executedSql) {
        return (DataSource) Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] { DataSource.class },
            (proxy, method, args) -> {
                Object result = invoke(method, delegate, args);
                if ("getConnection".equals(method.getName()) && result instanceof Connection conn) {
                    return wrapConnection(conn, executedSql);
                }
                return result;
            });
    }

    private static Connection wrapConnection(Connection delegate, List<String> executedSql) {
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] { Connection.class },
            (proxy, method, args) -> {
                if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0 && args[0] instanceof String sql) {
                    executedSql.add(sql);
                }
                Object result = invoke(method, delegate, args);
                if ("createStatement".equals(method.getName()) && result instanceof Statement st) {
                    return wrapStatement(st, executedSql);
                }
                return result;
            });
    }

    private static Statement wrapStatement(Statement delegate, List<String> executedSql) {
        return (Statement) Proxy.newProxyInstance(
            Statement.class.getClassLoader(),
            new Class<?>[] { Statement.class },
            (proxy, method, args) -> {
                if ("execute".equals(method.getName()) && args != null && args.length > 0 && args[0] instanceof String sql) {
                    executedSql.add(sql);
                }
                return invoke(method, delegate, args);
            });
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
