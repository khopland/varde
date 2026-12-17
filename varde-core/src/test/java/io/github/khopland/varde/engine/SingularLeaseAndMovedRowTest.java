package io.github.khopland.varde.engine;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * When a node keeps, drops and re-fences its cached SINGULAR shard leases; claims of rows that a concurrent
 * transaction moves to a new {@code ctid} after the claim took its snapshot; and resuming suspended COALESCE
 * tasks whose key has been pushed again.
 */
class SingularLeaseAndMovedRowTest {

    /** Advisory lock that {@link #gated} statements wait on after taking their snapshot. */
    private static final long GATE = 4242L;
    private static final long ALL_SHARDS = -1L;

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    private final PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
    private final DbClock clock = new DbClock(() -> Duration.ZERO);
    private final TaskClaimer claimer = new TaskClaimer(clock);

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
    // Shard leases
    // -----------------------------------------------------------------------

    @Test
    void renewalKeepsTheEpochOfLeasesTheNodeStillTrusts() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "lease-renew", Ordering.SINGULAR, 0);
            long node = node(conn, "lease-renew");
            assertThat(claimer.acquireSingularShards(conn, topic, node, true, 0)).isEqualTo(ALL_SHARDS);
            long before = epochSum(conn, topic);

            // A sibling slot has checked shards out for a claim that is on its way to the database
            TaskClaimer.ShardLeases leases = claimer.leases(topic, node);
            TaskClaimer.ShardCheckout inFlight = leases.tryCheckoutShards(8);
            assertThat(claimer.acquireSingularShards(conn, topic, node, true, 0)).isEqualTo(ALL_SHARDS);

            assertThat(epochSum(conn, topic)).as("a renewal must not fence the sibling's claim").isEqualTo(before);
            leases.releaseShards(inFlight, inFlight.mask());
            assertThat(leases.snapshotOwned()).isEqualTo(ALL_SHARDS);
        }
    }

    @Test
    void readyTaskBehindARunningOneOfItsKeyIsNoReasonToStealItsShard() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "lease-steal", Ordering.SINGULAR, 0);
            long owner = node(conn, "lease-steal");
            claimer.acquireSingularShards(conn, topic, owner, true, 0);
            push(conn, topic, "hot", "running", false);
            assertThat(protocol.claim(conn, topic, owner, 1, 0)).hasSize(1);
            push(conn, topic, "hot", "behind", false);
            long shard = queryLong(conn, "SELECT hashtext('hot') & 63");

            long thief = protocol.registerNode(conn, "lease-steal-thief", Duration.ofSeconds(60));
            TaskClaimer thiefClaimer = new TaskClaimer(clock);
            long epoch = epochOf(conn, topic, (short) shard);
            for (int i = 0; i < 3; i++) {
                assertThat(thiefClaimer.acquireSingularShards(conn, topic, thief, true, i)).isZero();
            }
            assertThat(epochOf(conn, topic, (short) shard)).as("the owner is not fenced").isEqualTo(epoch);

            // Another key of the same shard can run now, so its shard is worth taking
            String runnable = null;
            for (int i = 0; runnable == null; i++) {
                if (queryLong(conn, "SELECT hashtext('other-" + i + "') & 63") == shard) {
                    runnable = "other-" + i;
                }
            }
            push(conn, topic, runnable, "runnable", false);
            assertThat(thiefClaimer.acquireSingularShards(conn, topic, thief, true, 0)).isEqualTo(1L << shard);
        }
    }

    @Test
    void slotsKeepClaimingWithGoodLeasesWhileAnotherRenewsThem() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "lease-lock", Ordering.SINGULAR, 0);
            long node = node(conn, "lease-lock");
            claimer.acquireSingularShards(conn, topic, node, true, 0);
            TaskClaimer.ShardLeases leases = claimer.leases(topic, node);
            // A statement was lost while a renewal ran, which makes the next renewal due at once
            Short[] shards = new Short[64];
            Long[] epochs = new Long[64];
            for (short s = 0; s < 64; s++) {
                shards[s] = s;
                epochs[s] = epochOf(conn, topic, s);
            }
            leases.releaseShards(leases.tryCheckoutShards(1), 0L);
            leases.updateOwned(shards, epochs, clock.offsetMicros());
            assertThat(leases.needsRenew(clock.offsetMicros())).isTrue();
            long owned = leases.snapshotOwned();
            assertThat(Long.bitCount(owned)).isEqualTo(63);

            AtomicInteger executions = new AtomicInteger();
            JdbcProbe probe = new JdbcProbe();
            probe.before = _ -> executions.incrementAndGet();
            Connection probed = probe.wrap(conn);
            leases.renewLock.lock();
            try {
                CompletableFuture<Void> other = ensureLeasesAsync(probed, topic, node, leases);
                other.get(10, TimeUnit.SECONDS);
                assertThat(executions).as("left to the slot that is renewing").hasValue(0);
                assertThat(leases.snapshotOwned()).isEqualTo(owned);
            } finally {
                leases.renewLock.unlock();
            }
            ensureLeasesAsync(probed, topic, node, leases).get(10, TimeUnit.SECONDS);
            assertThat(leases.snapshotOwned()).as("nobody is renewing: this slot does").isEqualTo(ALL_SHARDS);

            // With nothing to claim with, there is nothing better to do than wait for the acquisition
            leases.releaseShards(leases.tryCheckoutAllFree(0L), 0L);
            CompletableFuture<Void> waiting;
            leases.renewLock.lock();
            try {
                waiting = ensureLeasesAsync(probed, topic, node, leases);
                Thread.sleep(100);
                assertThat(waiting).isNotDone();
            } finally {
                leases.renewLock.unlock();
            }
            waiting.get(10, TimeUnit.SECONDS);
            assertThat(leases.snapshotOwned()).isEqualTo(ALL_SHARDS);
        }
    }

    private CompletableFuture<Void> ensureLeasesAsync(
        Connection conn, short topic, long node, TaskClaimer.ShardLeases leases
    ) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread.ofPlatform().daemon(true).start(() -> {
            try {
                claimer.ensureLeases(conn, topic, node, 0, leases);
                done.complete(null);
            } catch (Throwable t) {
                done.completeExceptionally(t);
            }
        });
        return done;
    }

    @Test
    void reacquiringAnEvictedLeaseFencesTheStatementThatMayStillRun() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "lease-evict", Ordering.SINGULAR, 0);
            long node = node(conn, "lease-evict");
            claimer.acquireSingularShards(conn, topic, node, true, 0);
            TaskClaimer.ShardLeases leases = claimer.leases(topic, node);

            // The client lost this statement (broken connection); the server may still execute it
            TaskClaimer.ShardCheckout lost = leases.tryCheckoutShards(2);
            leases.releaseShards(lost, 0L);
            assertThat(leases.snapshotOwned()).isEqualTo(~lost.mask());
            assertThat(leases.needsRenew(0L)).as("the next claim re-acquires a dropped lease").isTrue();

            claimer.acquireSingularShards(conn, topic, node, false, 0);
            assertThat(leases.snapshotOwned()).isEqualTo(ALL_SHARDS);
            for (int i = 0; i < lost.shards().length; i++) {
                assertThat(epochOf(conn, topic, lost.shards()[i])).isGreaterThan(lost.epochs()[i]);
            }
        }
    }

    @Test
    void renewalDoesNotRestoreALeaseEvictedWhileItRan() throws Exception {
        try (Connection conn = ds.getConnection();
             Connection blocker = ds.getConnection();
             Connection renewer = ds.getConnection()) {
            short topic = topic(conn, "lease-evict-race", Ordering.SINGULAR, 0);
            long node = node(conn, "lease-evict-race");
            claimer.acquireSingularShards(conn, topic, node, true, 0);
            TaskClaimer.ShardLeases leases = claimer.leases(topic, node);
            TaskClaimer.ShardCheckout lost = leases.tryCheckoutShards(1);

            CompletableFuture<Long> renewal;
            blocker.setAutoCommit(false);
            try {
                exec(blocker, "SELECT 1 FROM varde.singular_shard WHERE topic_id = " + topic + " FOR SHARE");
                renewal = runUntilBlocked(renewer,
                    () -> claimer.acquireSingularShards(renewer, topic, node, false, 0));
                // The renewal was sent while the lease was still trusted; the claim fails before it returns
                leases.releaseShards(lost, 0L);
            } finally {
                blocker.rollback();
                blocker.setAutoCommit(true);
            }
            renewal.get(10, TimeUnit.SECONDS);
            assertThat(leases.snapshotOwned()).isEqualTo(~lost.mask());

            claimer.acquireSingularShards(conn, topic, node, false, 0);
            assertThat(leases.snapshotOwned()).isEqualTo(ALL_SHARDS);
            assertThat(epochOf(conn, topic, lost.shards()[0])).isGreaterThan(lost.epochs()[0]);
        }
    }

    @Test
    void pausedTopicAndFencedCompletionKeepLeases() throws Exception {
        TaskCompleter completer = new TaskCompleter(clock, claimer);
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "lease-keep", Ordering.SINGULAR, 0);
            long node = node(conn, "lease-keep");
            claimer.acquireSingularShards(conn, topic, node, true, 0);
            TaskClaimer.ShardLeases leases = claimer.leases(topic, node);

            exec(conn, "UPDATE varde.topic SET paused_at = now() WHERE id = " + topic);
            assertThat(claimer.claimSingularSingleStatement(conn, topic, node, 8, 0, true)).isEmpty();
            assertThat(leases.snapshotOwned()).as("paused").isEqualTo(ALL_SHARDS);
            exec(conn, "UPDATE varde.topic SET paused_at = NULL WHERE id = " + topic);

            assertThatThrownBy(() -> completer.completeAndClaimSingularSingleStatement(
                conn, node, new long[] { 987_654_321L }, new int[] { 1 }, topic, 8, 0, true))
                .isInstanceOf(SQLException.class)
                .extracting(e -> ((SQLException) e).getSQLState())
                .isEqualTo(PostgresProtocol.SQLSTATE_FENCED);
            assertThat(leases.snapshotOwned()).as("fenced").isEqualTo(ALL_SHARDS);
        }
    }

    @Test
    void claimRetriesWhenItsShardsAreFencedAfterTheStealStep() throws Exception {
        try (Connection conn = ds.getConnection(); Connection other = ds.getConnection()) {
            short topic = topic(conn, "lease-retry", Ordering.SINGULAR, 0);
            long node = node(conn, "lease-retry");
            long taskId = push(conn, topic, "k", "v1", false);

            // The clock is read before every acquire and every claim: 3 reads to acquire, 1 for each of the
            // first claim and the sweep, 1 to steal, 1 for the claim after it. Fence all of them.
            AtomicInteger reads = new AtomicInteger();
            TaskClaimer contended = new TaskClaimer(new DbClock(() -> {
                if (reads.incrementAndGet() <= 7) {
                    try {
                        exec(other, "UPDATE varde.singular_shard SET epoch = epoch + 1 WHERE topic_id = " + topic);
                    } catch (SQLException e) {
                        throw new IllegalStateException(e);
                    }
                }
                return Duration.ZERO;
            }));
            assertThat(contended.claimSingularSingleStatement(conn, topic, node, 1, 0, true))
                .extracting(ClaimedRow::taskId)
                .containsExactly(taskId);
        }
    }

    // -----------------------------------------------------------------------
    // Rows moved by a concurrent COALESCE push after the claim took its snapshot
    // -----------------------------------------------------------------------

    @Test
    void fifoClaimTakesAMovedRow() throws Exception {
        assertClaimsMovedRow("moved-fifo", Ordering.FIFO, TaskClaimer.SQL_CLAIM_FIFO_WITH_CONTEXT, (ps, topic, node) -> {
            ps.setLong(1, 0L);
            ps.setLong(2, node);
            ps.setLong(3, 0L);
            ps.setShort(4, topic);
            ps.setShort(5, topic);
            ps.setInt(6, 1);
            ps.setLong(7, node);
        });
    }

    @Test
    void fifoClaimBodyTakesAMovedRow() throws Exception {
        assertClaimsMovedRow("moved-fifo-body", Ordering.FIFO, TaskClaimer.SQL_CLAIM_FIFO_BODY, (ps, topic, node) -> {
            ps.setShort(1, topic);
            ps.setShort(2, topic);
            ps.setInt(3, 1);
            ps.setLong(4, node);
        });
    }

    @Test
    void singularBatchClaimTakesAMovedRow() throws Exception {
        assertClaimsMovedRow("moved-singular", Ordering.SINGULAR, TaskClaimer.SQL_CLAIM_SINGULAR_BATCH, (ps, topic, node) -> {
            Short[] shards = new Short[64];
            for (short i = 0; i < 64; i++) {
                shards[i] = i;
            }
            ps.setShort(1, topic);
            ps.setArray(2, ps.getConnection().createArrayOf("smallint", shards));
            ps.setShort(3, topic);
            ps.setArray(4, ps.getConnection().createArrayOf("smallint", shards));
            ps.setShort(5, topic);
            ps.setShort(6, topic);
            ps.setInt(7, 4);
            ps.setShort(8, topic);
            ps.setInt(9, 1);
            ps.setLong(10, node);
        });
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 7 })
    void fifoCompleteAndClaimTakesAMovedRow(int retentionDays) throws Exception {
        try (Connection conn = ds.getConnection();
             Connection mover = ds.getConnection();
             Connection worker = ds.getConnection()) {
            short topic = topic(conn, "moved-complete-" + retentionDays, Ordering.FIFO, retentionDays);
            long node = node(conn, "moved-complete-" + retentionDays);
            push(conn, topic, "done", "v", false);
            ClaimedRow done = protocol.claim(conn, topic, node, 1, 0).getFirst();
            long taskId = push(conn, topic, "k", "v1", true);

            CompletableFuture<List<ClaimedRow>> next;
            mover.setAutoCommit(false);
            try {
                // The completion waits for this lock after its snapshot, before it looks for ready rows
                exec(mover, "SELECT 1 FROM varde.run_queue WHERE task_id = " + done.taskId() + " FOR UPDATE");
                next = runUntilBlocked(worker, () -> protocol.completeAndClaimFifoSingleStatement(
                    worker, node, new long[] { done.taskId() }, new int[] { done.claimToken() }, topic, 1, true));
                assertThat(push(mover, topic, "k", "v2", true)).isEqualTo(taskId);
                mover.commit();
            } finally {
                mover.rollback();
                mover.setAutoCommit(true);
            }
            assertThat(next.get(10, TimeUnit.SECONDS)).singleElement().satisfies(row -> {
                assertThat(row.taskId()).isEqualTo(taskId);
                assertThat(new String(row.payload(), StandardCharsets.UTF_8)).isEqualTo("v2");
            });
        }
    }

    @Test
    void singularOwnedCompleteAndClaimHandlesMovedDoneAndReadyRows() throws Exception {
        TaskCompleter completer = new TaskCompleter(clock, claimer);
        try (Connection conn = ds.getConnection();
             Connection mover = ds.getConnection();
             Connection worker = ds.getConnection()) {
            short topic = topic(conn, "moved-owned-complete", Ordering.SINGULAR, 0);
            long node = node(conn, "moved-owned-complete");
            push(conn, topic, "done", "v", false);
            ClaimedRow done = claimer.claimSingularSingleStatement(conn, topic, node, 64, 0, true).getFirst();
            long taskId = push(conn, topic, "k", "v1", true);

            CompletableFuture<List<ClaimedRow>> next;
            mover.setAutoCommit(false);
            try {
                exec(mover, "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = " + done.taskId());
                // A completion searches 8 shards: check out the others so that it gets the ready task's shard
                TaskClaimer.ShardLeases leases = claimer.leases(topic, node);
                long shard = queryLong(conn, "SELECT lane_shard FROM varde.run_queue WHERE task_id = " + taskId);
                TaskClaimer.ShardCheckout others = checkoutAllExcept(leases, shard);
                try {
                    next = runUntilBlocked(worker, () -> completer.completeAndClaimSingularSingleStatement(
                        worker, node, new long[] { done.taskId() }, new int[] { done.claimToken() }, topic, 8, 0, true));
                } finally {
                    leases.releaseShards(others, others.mask());
                }
                assertThat(push(mover, topic, "k", "v2", true)).isEqualTo(taskId);
                mover.commit();
            } finally {
                mover.rollback();
                mover.setAutoCommit(true);
            }
            assertThat(next.get(10, TimeUnit.SECONDS)).singleElement().satisfies(row -> {
                assertThat(row.taskId()).isEqualTo(taskId);
                assertThat(new String(row.payload(), StandardCharsets.UTF_8)).isEqualTo("v2");
            });
            assertThat(queryLong(conn, "SELECT count(*) FROM varde.run_queue WHERE task_id = " + done.taskId())).isZero();
        }
    }

    @Test
    void housekeepingPromotesAndExpiresMovedRows() throws Exception {
        try (Connection conn = ds.getConnection();
             Connection mover = ds.getConnection();
             Connection worker = ds.getConnection()) {
            short topic = topic(conn, "moved-housekeep", Ordering.FIFO, 0);
            long due = push(conn, topic, "due", "v", false);
            long expired = push(conn, topic, "expired", "v", false);
            exec(conn, "UPDATE varde.run_queue SET state = 2, run_at = now() - interval '1 minute' WHERE task_id = " + due);
            exec(conn, "UPDATE varde.run_queue SET expires_at = now() - interval '1 minute' WHERE task_id = " + expired);
            String sql = gated(HousekeepingStore.SQL_HOUSEKEEP,
                "SELECT (now() +", "SELECT (CASE WHEN pg_advisory_xact_lock(" + GATE + ") IS NOT NULL THEN now() END +");

            runWhileRowsMove(worker, mover, sql, ps -> {
                ps.setLong(1, 0L);
                ps.setLong(2, 0L);
                for (int i = 3; i <= 9; i++) {
                    ps.setInt(i, 100);
                }
            }, () -> exec(mover, "UPDATE varde.run_queue SET priority = priority + 1 WHERE topic_id = " + topic));

            assertThat(queryLong(conn, "SELECT state FROM varde.run_queue WHERE task_id = " + due)).isZero();
            assertThat(queryLong(conn, "SELECT count(*) FROM varde.run_queue WHERE task_id = " + expired)).isZero();
        }
    }

    // -----------------------------------------------------------------------
    // Resuming suspended COALESCE tasks
    // -----------------------------------------------------------------------

    @Test
    void resumeSucceedsWhenTheKeyWasPushedAgain() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "resume-conflict", Ordering.FIFO, 0);
            long old1 = push(conn, topic, "k", "v1", true);
            suspend(conn, old1);
            long old2 = push(conn, topic, "k", "v2", true);
            suspend(conn, old2);
            long waiting = push(conn, topic, "k", "v3", true);
            long unrelated = push(conn, topic, "other", "v", true);
            suspend(conn, unrelated);

            assertThat(protocol.resumeSuspended(conn, AdminTarget.ids(new long[] { old1, old2, unrelated })).affected())
                .isEqualTo(3);

            // The task pushed last still absorbs new pushes for its key, and so does the unrelated one
            assertThat(push(conn, topic, "k", "v4", true)).isEqualTo(waiting);
            assertThat(push(conn, topic, "other", "v", true)).isEqualTo(unrelated);
        }
    }

    @Test
    void resumingSeveralTasksForOneKeyKeepsTheNewestCoalescable() throws Exception {
        try (Connection conn = ds.getConnection()) {
            short topic = topic(conn, "resume-siblings", Ordering.FIFO, 0);
            long old1 = push(conn, topic, "k", "v1", true);
            suspend(conn, old1);
            long old2 = push(conn, topic, "k", "v2", true);
            suspend(conn, old2);

            assertThat(protocol.resumeSuspended(conn, AdminTarget.ids(new long[] { old1, old2 })).affected()).isEqualTo(2);
            assertThat(push(conn, topic, "k", "v3", true)).isEqualTo(old2);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void resumeSurvivesAPushThatCommitsWhileItRuns(boolean autoCommit) throws Exception {
        try (Connection conn = ds.getConnection();
             Connection pusher = ds.getConnection();
             Connection admin = ds.getConnection()) {
            short topic = topic(conn, "resume-race-" + autoCommit, Ordering.FIFO, 0);
            long old = push(conn, topic, "k", "v1", true);
            suspend(conn, old);

            CompletableFuture<Integer> resumed;
            pusher.setAutoCommit(false);
            admin.setAutoCommit(autoCommit);
            try {
                push(pusher, topic, "k", "v2", true);
                resumed = runUntilBlocked(admin,
                    () -> protocol.resumeSuspended(admin, AdminTarget.ids(new long[] { old })).affected());
                pusher.commit();
                assertThat(resumed.get(10, TimeUnit.SECONDS)).isEqualTo(1);
                if (!autoCommit) {
                    admin.commit();
                }
            } finally {
                pusher.rollback();
                pusher.setAutoCommit(true);
                if (!autoCommit) {
                    admin.rollback();
                }
                admin.setAutoCommit(true);
            }
            assertThat(queryLong(conn, "SELECT count(*) FROM varde.run_queue WHERE state = 0 AND topic_id = " + topic))
                .isEqualTo(2);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private interface ClaimBinder {
        void bind(PreparedStatement ps, short topic, long node) throws SQLException;
    }

    private interface Binder {
        void bind(PreparedStatement ps) throws SQLException;
    }

    private interface Move {
        void run() throws SQLException;
    }

    /** Runs the claim as sent, except that it waits on {@link #GATE} once it has its snapshot. */
    private void assertClaimsMovedRow(String name, Ordering ordering, String claimSql, ClaimBinder binder) throws Exception {
        try (Connection conn = ds.getConnection();
             Connection mover = ds.getConnection();
             Connection worker = ds.getConnection()) {
            short topic = topic(conn, name, ordering, 0);
            long node = node(conn, name);
            long taskId = push(conn, topic, "k", "v1", true);
            String sql = gated(claimSql, "t.paused_at IS NULL",
                "t.paused_at IS NULL AND pg_advisory_xact_lock(" + GATE + ") IS NOT NULL");

            runWhileRowsMove(worker, mover, sql, ps -> binder.bind(ps, topic, node),
                () -> assertThat(push(mover, topic, "k", "v2", true)).isEqualTo(taskId));

            assertThat(queryLong(conn, "SELECT state FROM varde.run_queue WHERE task_id = " + taskId)).isEqualTo(1L);
            assertThat(queryLong(conn, "SELECT claims FROM varde.run_queue WHERE task_id = " + taskId)).isEqualTo(1L);
        }
    }

    private static String gated(String sql, String target, String replacement) {
        assertThat(sql).contains(target);
        return sql.replace(target, replacement);
    }

    private static void runWhileRowsMove(Connection worker, Connection mover, String sql, Binder binder, Move move)
            throws Exception {
        CompletableFuture<Integer> rows;
        mover.setAutoCommit(false);
        try {
            exec(mover, "SELECT pg_advisory_xact_lock(" + GATE + ")");
            rows = runUntilBlocked(worker, () -> {
                try (PreparedStatement ps = worker.prepareStatement(sql)) {
                    binder.bind(ps);
                    int n = 0;
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            n++;
                        }
                    }
                    return n;
                }
            });
            move.run();
            mover.commit();
        } finally {
            mover.rollback();
            mover.setAutoCommit(true);
        }
        rows.get(10, TimeUnit.SECONDS);
    }

    /** Starts {@code work} on {@code conn} in another thread and returns once its backend waits for a lock. */
    private static <T> CompletableFuture<T> runUntilBlocked(Connection conn, Callable<T> work) throws Exception {
        long pid = queryLong(conn, "SELECT pg_backend_pid()");
        CompletableFuture<T> result = new CompletableFuture<>();
        Thread.ofVirtual().start(() -> {
            try {
                result.complete(work.call());
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        try (Connection probe = ds.getConnection()) {
            while (queryLong(probe, "SELECT count(*) FROM pg_locks WHERE NOT granted AND pid = " + pid) == 0) {
                assertThat(result).as("statement finished without waiting").isNotDone();
                assertThat(System.nanoTime()).as("statement never waited").isLessThan(deadline);
                Thread.sleep(10);
            }
        }
        return result;
    }

    private static TaskClaimer.ShardCheckout checkoutAllExcept(TaskClaimer.ShardLeases leases, long shard) {
        TaskClaimer.ShardCheckout checkout = leases.tryCheckoutAllFree(1L << shard);
        assertThat(checkout.mask()).isEqualTo(~(1L << shard));
        return checkout;
    }

    private short topic(Connection conn, String name, Ordering ordering, int retentionDays) throws SQLException {
        return protocol.ensureTopic(conn, name,
            TopicOptions.builder().ordering(ordering).succeededRetentionDays(retentionDays).build());
    }

    /** Registers the only live node, so that its fair share is every shard. */
    private long node(Connection conn, String name) throws SQLException {
        exec(conn, "UPDATE varde.node SET stopped_at = now() WHERE stopped_at IS NULL");
        return protocol.registerNode(conn, name + "-node", Duration.ofSeconds(60));
    }

    private long push(Connection conn, short topic, String key, String payload, boolean coalesce) throws SQLException {
        return protocol.pushBatch(conn, topic, List.of(new EncodedPush(
            key, "text", payload.getBytes(StandardCharsets.UTF_8), "{}", "{}",
            coalesce, (short) 0, null, null, null, null, null
        ))).getFirst().taskId();
    }

    private void suspend(Connection conn, long taskId) throws SQLException {
        assertThat(protocol.suspendTasks(conn, AdminTarget.ids(new long[] { taskId }), null).affected()).isEqualTo(1);
    }

    private static long epochOf(Connection conn, short topic, short shard) throws SQLException {
        return queryLong(conn,
            "SELECT epoch FROM varde.singular_shard WHERE topic_id = " + topic + " AND lane_shard = " + shard);
    }

    private static long epochSum(Connection conn, short topic) throws SQLException {
        return queryLong(conn, "SELECT sum(epoch)::bigint FROM varde.singular_shard WHERE topic_id = " + topic);
    }

    private static long queryLong(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static void exec(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
