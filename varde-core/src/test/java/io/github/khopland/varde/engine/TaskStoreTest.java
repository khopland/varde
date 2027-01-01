package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/** Cases that SqlStateMachineRandomTest does not get to: dead nodes, long histories and statements that overlap. */
class TaskStoreTest {

    private static HikariDataSource ds;
    private static VardeEngine engine;
    private static int topics;

    private Connection conn;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(20);
        engine = (VardeEngine) Varde.builder(ds).nodeName("unstarted").migrateSchema(false).build();
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @BeforeEach
    void connect() throws SQLException {
        conn = ds.getConnection();
    }

    @AfterEach
    void disconnect() throws SQLException {
        conn.close();
    }

    // ---- nodes ----

    @Test
    void aNodeWithoutALeaseClaimsNothing() throws SQLException {
        int topic = topic(TopicOptions.builder());
        push(topic, append("k"));
        long expired = node();
        TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + expired);
        long stopped = node();
        TestDb.update(ds, "UPDATE varde.node SET stopped_at = now() WHERE id = " + stopped);

        assertThat(claim(topic, 0, expired, 1)).isEmpty();
        assertThat(claim(topic, 0, stopped, 1)).isEmpty();
        assertThat(claim(topic, 0, node(), 1)).hasSize(1);
    }

    @Test
    void aTaskWhoseNodesKeepDyingIsDeadLettered() throws SQLException {
        int topic = topic(TopicOptions.builder().retryPolicy(RetryPolicy.standard().attempts(2)));
        long task = push(topic, append("k")).getFirst().taskId();
        try (CapturedLog log = new CapturedLog()) {
            for (int crash = 1; crash <= 6; crash++) {
                long node = node();
                assertThat(claim(topic, 0, node, 1)).singleElement().satisfies(r -> assertThat(r.taskId()).isEqualTo(task));
                TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + node);
                assertThat(engine.housekeeper.runOnce()).isEqualTo(1);
                assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node WHERE stopped_at IS NOT NULL AND id = " + node)).isEqualTo(1);
                assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE stage = 0 AND node_id IS NULL AND lease_requeues = "
                    + crash + " AND task_id = " + task)).isEqualTo(crash <= 5 ? 1 : 0);
            }
            assertThat(log.lines("ERROR " + FailureLog.NAME)).singleElement().asString()
                .contains("task " + task + " is now a dead letter, because every node that ran it died");
        }
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.task_outcome WHERE outcome = 6 AND last_error LIKE '%crash loop%'"
            + " AND task_id = " + task)).isEqualTo(1);
    }

    /** No handler gets to say anything about these, so only the database can push what follows. */
    @Test
    void tasksWhoseNodesKeepDyingGetTheirFollowUpsInOrder() throws SQLException {
        int undo = topic(TopicOptions.builder().ordering(Ordering.SINGULAR));
        String undoName = text("SELECT name FROM varde.topic WHERE id = " + undo);
        int topic = topic(TopicOptions.builder().retryPolicy(RetryPolicy.standard().attempts(2)).onDeadLetter(TopicRef.keyOnly(undoName)));
        long node = node();
        List<Long> tasks = push(topic, append("k"), append("other"), append("k")).stream().map(PushResult::taskId).toList();
        assertThat(claim(topic, 0, node, 3)).hasSize(3);
        TestDb.update(ds, "UPDATE varde.run_queue SET lease_requeues = 5, system_meta = '{\"once\": \"{}\", \"cursor\": \"7\","
            + " \"first_run\": \"1:2\", \"trace\": \"t\"}' WHERE topic_id = " + topic);
        TestDb.update(ds, "UPDATE varde.run_queue SET root_id = " + tasks.getFirst() + " WHERE task_id = " + tasks.get(1));
        TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + node);
        assertThat(engine.housekeeper.runOnce()).isEqualTo(3);

        assertThat(text("SELECT string_agg(parent_id || ' ' || root_id || ' ' || identifier || ' ' || lane_key || ' ' || system_meta, ', '"
            + " ORDER BY task_id) FROM varde.run_queue WHERE topic_id = " + undo))
            .isEqualTo("%1$d %1$d k k {\"trace\": \"t\"}, %2$d %1$d other other {\"trace\": \"t\"}, %3$d %3$d k k {\"trace\": \"t\"}"
                .formatted(tasks.toArray()));
    }

    /** RetryPolicy.FOREVER (Integer.MAX_VALUE attempts) must cap crash-loop requeues before smallint overflows. */
    @Test
    void crashLoopGuardStillCapsForeverRetryPolicyWithoutSmallintOverflow() throws SQLException {
        int topic = topic(TopicOptions.builder().retryPolicy(RetryPolicy.standard().giveUpAfter(Duration.ofDays(30))));
        long task = push(topic, append("k")).getFirst().taskId();
        TestDb.update(ds, "UPDATE varde.run_queue SET lease_requeues = 100 WHERE task_id = " + task);

        long node = node();
        assertThat(claim(topic, 0, node, 1)).singleElement().satisfies(r -> assertThat(r.taskId()).isEqualTo(task));
        TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + node);
        assertThat(engine.housekeeper.runOnce()).isEqualTo(1);

        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.task_outcome WHERE outcome = 6 AND error_signature = 'varde:crash_loop'"
            + " AND task_id = " + task)).isEqualTo(1);
    }

    /** A task whose cancel_requested_at was set before claim surfaces isCancelRequested() immediately on claim. */
    @Test
    void claimedRowCarriesPreExistingCancelRequestAndHousekeeperDrainsCancelledBatches() throws SQLException {
        int topic = topic(TopicOptions.builder());
        long batch = engine.batchStore.create(conn, "aborted", null, null);
        long t1 = push(topic, new EncodedPush("k1", "text", null, null, null, Insertion.APPEND, (short) 0, null, null,
            null, null, null, null, null, null, false, null, batch, false, null)).getFirst().taskId();
        long t2 = push(topic, new EncodedPush("k2", "text", null, null, null, Insertion.APPEND, (short) 0, null, null,
            null, null, null, null, null, null, false, null, batch, false, null)).getFirst().taskId();

        // Simulate Tx 1 of batches().cancel(batch) committing before a crash prevents finishCancel() from running
        TestDb.update(ds, "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE batch_id = " + batch);
        assertThat(engine.batchStore.cancel(conn, batch)).isTrue();

        // 1) A worker claiming t1 in the cancel window immediately sees cancelRequested = true
        long node = node();
        List<ClaimedRow> claimed = claim(topic, 0, node, 1);
        assertThat(claimed).singleElement().satisfies(row -> {
            assertThat(row.taskId()).isEqualTo(t1);
            assertThat(row.cancelRequested()).isTrue();
        });

        // 2) Housekeeper sweep cancels the remaining waiting member t2 of the cancelled batch
        assertThat(engine.housekeeper.cancelBatches()).isEqualTo(1);
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE task_id = " + t2)).isZero();
        assertThat(TestDb.query(ds, "SELECT cancelled_count FROM varde.task_batch WHERE batch_id = " + batch)).isEqualTo(1);
    }

    /** save_once.sql merges individual step entries in Postgres so concurrent transactions do not clobber or leak steps. */
    @Test
    void saveOnceMergesIndividualStepsAtomicallyInPostgres() throws SQLException {
        int topic = topic(TopicOptions.builder());
        long task = push(topic, append("k")).getFirst().taskId();
        long node = node();
        ClaimedRow row = claim(topic, 0, node, 1).getFirst();

        assertThat(engine.tasks.saveOnce(conn, row.claim(), "{\"stepA\":\"text YQ==\"}")).isTrue();
        assertThat(engine.tasks.saveOnce(conn, row.claim(), "{\"stepB\":\"text Yg==\"}")).isTrue();

        String stored;
        try (var st = conn.createStatement();
             var rs = st.executeQuery("SELECT system_meta ->> 'once' FROM varde.run_queue WHERE task_id = " + task)) {
            assertThat(rs.next()).isTrue();
            stored = rs.getString(1);
        }
        assertThat(HeadersJson.decode(stored))
            .containsEntry("stepA", "text YQ==")
            .containsEntry("stepB", "text Yg==");
    }

    @Test
    void claimsThatEndedWellDoNotCountAsCrashes() throws SQLException {
        int topic = topic(TopicOptions.builder());
        long task = push(topic, append("k")).getFirst().taskId();
        long node = node();
        for (int i = 1; i <= 25; i++) {
            assertThat(claim(topic, 0, node, 1)).hasSize(1);
            if (i < 25) {
                settle(task, i, -2, 0L);
            }
        }
        TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + node);
        engine.housekeeper.runOnce();
        assertThat(TestDb.query(ds, "SELECT lease_requeues FROM varde.run_queue WHERE stage = 0 AND task_id = " + task)).isEqualTo(1);
    }

    @Test
    void nodesAreForgottenOnceTheirRetentionHasPassedAndTheyHoldNothing() throws SQLException {
        int topic = topic(TopicOptions.builder());
        push(topic, append("k"));
        long holds = node();
        assertThat(claim(topic, 0, holds, 1)).hasSize(1);
        long stopped = node();
        long crashed = node();
        long recent = node();
        long live = node();
        TestDb.update(ds, "UPDATE varde.node SET stopped_at = now() - interval '30 days', expires_at = now() - interval '30 days' "
            + "WHERE id IN (" + holds + ", " + stopped + ")");
        TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '30 days' WHERE id = " + crashed);
        TestDb.update(ds, "UPDATE varde.node SET stopped_at = now() - interval '1 hour' WHERE id = " + recent);

        engine.housekeeper.prune();

        assertThat(List.of(holds, stopped, crashed, recent, live))
            .filteredOn(id -> count("SELECT count(*) FROM varde.node WHERE id = " + id) == 1)
            .containsExactly(holds, recent, live);
    }

    @Test
    void whatWasDoneByHandIsForgottenOnceItsRetentionHasPassed() throws SQLException {
        TestDb.update(ds, "TRUNCATE varde.admin_action"); // other tests here do things by hand too
        for (int days : new int[] {60, 31, 29, 0}) {
            TestDb.update(ds, "INSERT INTO varde.admin_action (at, action, node, tasks) VALUES (now() - interval '" + days
                + " days', 'OTHER', 'n" + days + "', 0)");
        }
        engine.housekeeper.prune();
        assertThat(engine.admin().history().latest(null, 10)).extracting(AdminAction::node).containsExactly("n0", "n29");
    }

    // ---- settling ----

    @Test
    void theBackoffStaysAtItsMaximumAfterManyFailures() throws SQLException {
        int topic = topic(TopicOptions.builder().retryPolicy(
            RetryPolicy.standard().attempts(1_000).withBackoff(Duration.ofSeconds(1), Duration.ofMinutes(5))));
        long task = push(topic, append("k")).getFirst().taskId();
        claim(topic, 0, node(), 1);
        TestDb.update(ds, "UPDATE varde.run_queue SET failures = 900 WHERE task_id = " + task);
        settle(task, 1, 0, null);
        assertThat(TestDb.query(ds, "SELECT extract(epoch FROM run_at - now())::int FROM varde.run_queue WHERE task_id = " + task))
            .isBetween(200L, 400L);
    }

    @ParameterizedTest
    @CsvSource({ "0, 2", "-2, 2", "1, 1", "6, 6" })
    void aCancelRequestThatCommitsWhileATaskSettlesCounts(int kind, int outcome) throws Exception {
        int topic = topic(TopicOptions.builder().succeededRetentionDays(1));
        long task = push(topic, append("k")).getFirst().taskId();
        claim(topic, 0, node(), 1);
        try (Connection admin = ds.getConnection()) {
            admin.setAutoCommit(false);
            admin.createStatement().executeUpdate("UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = " + task);
            CompletableFuture<Void> settling = CompletableFuture.runAsync(() -> {
                try {
                    settle(task, 1, kind, 0L);
                } catch (SQLException e) {
                    throw new CompletionException(e);
                }
            });
            TestDb.awaitLockWait(ds);
            admin.commit();
            admin.setAutoCommit(true);
            settling.get(10, TimeUnit.SECONDS);
        }
        assertThat(TestDb.query(ds, "SELECT outcome FROM varde.task_outcome WHERE task_id = " + task)).isEqualTo(outcome);
    }

    /** The task is then finished by a statement that writes no outcome, so what other outcomes keep must not count. */
    @ParameterizedTest
    @CsvSource({ "PT0S, P1D, true", "P1D, PT0S, false" })
    void aClaimSaysWhetherASuccessLeavesNothingBehind(Duration succeeded, Duration others, boolean nothing) throws SQLException {
        int topic = topic(TopicOptions.builder().retention(Retention.allOutcomes(others).withSucceeded(succeeded)));
        push(topic, append("k"));
        assertThat(claim(topic, 0, node(), 1)).singleElement().extracting(ClaimedRow::lean).isEqualTo(nothing);
    }

    // ---- limits per key ----

    /** Claims that overlap may each see room for a task, but the unique index lets only as many in as there are slots. */
    @ParameterizedTest
    @CsvSource({ "SINGULAR, 1", "FAIR, 1", "FAIR, 3" })
    void overlappingClaimsKeepToTheLimitPerKey(Ordering ordering, int limit) throws Exception {
        TopicOptions.Builder options = TopicOptions.builder().ordering(ordering);
        int topic = topic(ordering == Ordering.FAIR ? options.maxConcurrencyPerKey(limit) : options);
        push(topic, IntStream.range(0, 300).mapToObj(i -> append("k" + i % 2)).toArray(EncodedPush[]::new));
        List<Future<?>> claimers = new ArrayList<>();
        try (ExecutorService threads = Executors.newFixedThreadPool(8)) {
            for (int i = 0; i < 8; i++) {
                long node = node();
                claimers.add(threads.submit(() -> {
                    try (Connection own = ds.getConnection()) {
                        while (count("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + topic) > 0) {
                            for (ClaimedRow row : tryClaim(own, topic, Codes.of(ordering), node)) {
                                assertThat(count("SELECT max(n) FROM (SELECT count(*) AS n FROM varde.run_queue WHERE stage = 1"
                                    + " AND topic_id = " + topic + " GROUP BY lane_key) x")).isLessThanOrEqualTo(limit);
                                assertThat(engine.tasks.commit(own, List.of(new TaskStore.Decided(row.claim(), 1, null, null)), null, true)
                                    .settled()).hasSize(1);
                            }
                        }
                        return null;
                    }
                }));
            }
            for (Future<?> claimer : claimers) {
                claimer.get(60, TimeUnit.SECONDS);
            }
        }
    }

    /** The race that model/Claims.tla finds without lane_check.sql: another task of the key ran during the claim. */
    @ParameterizedTest
    @ValueSource(strings = {
        "WITH dead AS (DELETE FROM varde.run_queue WHERE task_id = 0 RETURNING *) INSERT INTO varde.task_outcome (task_id, "
            + "topic_id, created_at, completed_at, claims, failures, outcome, identifier) "
            + "SELECT nextval('varde.task_id_seq'), topic_id, now(), now(), 1, 1, 6, identifier FROM dead",
        "UPDATE varde.run_queue SET task_id = nextval('varde.task_id_seq'), node_id = NULL, stage = 3, lane_slot = -1 WHERE task_id = 0"
    })
    void aClaimDoesNotPassWhatBlockedTheKeyWhileItRan(String block) throws Exception {
        int topic = topic(TopicOptions.builder().ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED));
        long node = node();
        long blocked = push(topic, append("k")).getFirst().taskId();
        long free = push(topic, append("other")).getFirst().taskId();
        try (Connection other = ds.getConnection(); ExecutorService thread = Executors.newSingleThreadExecutor()) {
            other.setAutoCommit(false);
            try (Statement st = other.createStatement()) {
                st.execute("INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key, lane_slot, stage, "
                    + "claims, node_id, priority) VALUES (0, " + topic + ", now(), now(), 'k', 'k', 0, 1, 1, " + node + ", 1)");
                Future<List<ClaimedRow>> claim = thread.submit(() -> claim(topic, 1, node, 10));
                TestDb.awaitLockWait(ds);
                st.execute(block);
                other.commit();
                assertThat(claim.get(10, TimeUnit.SECONDS)).extracting(ClaimedRow::taskId).containsExactly(free);
            }
            other.setAutoCommit(true);
        }
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE stage = 0 AND claims = 0 AND node_id IS NULL AND lane_slot IS NULL"
            + " AND task_id = " + blocked)).isEqualTo(1);
    }

    private static List<ClaimedRow> tryClaim(Connection own, int topic, int ordering, long node) throws SQLException {
        try {
            return engine.tasks.commit(own, List.of(), new TaskStore.Claim(topic, ordering, false, node, 2, ""), true).claimed();
        } catch (SQLException e) {
            assertThat(e.getSQLState()).as("another claim was first").isEqualTo("23505");
            return List.of();
        }
    }

    // ---- pushes ----

    @Test
    void aLaterCoalescingPushDoesNotDelayAReadyTask() throws SQLException {
        int topic = topic(TopicOptions.builder());
        PushResult first = push(topic, encoded("k", "a", Insertion.COALESCE, null)).getFirst();
        PushResult second = push(topic, encoded("k", "b", Insertion.COALESCE, 3_600_000_000L)).getFirst();
        assertThat(second).isEqualTo(new PushResult(first.taskId(), PushResult.Status.COALESCED));
        assertThat(claim(topic, 0, node(), 1)).singleElement().satisfies(r -> assertThat(text(r.payload())).isEqualTo("b"));
    }

    @Test
    void replaceCancelsWaitingTasksAndLeavesRunningOnes() throws SQLException {
        int topic = topic(TopicOptions.builder().replaceable(true));
        long running = push(topic, append("k")).getFirst().taskId();
        assertThat(claim(topic, 0, node(), 1)).hasSize(1);
        long ready = push(topic, append("k")).getFirst().taskId();
        long scheduled = push(topic, encoded("k", "later", Insertion.APPEND, 60_000_000L)).getFirst().taskId();
        long other = push(topic, append("other")).getFirst().taskId();

        List<PushResult> results = push(topic, encoded("k", "first", Insertion.REPLACE, null), encoded("k", "last", Insertion.REPLACE, null));

        assertThat(results).extracting(PushResult::status).containsOnly(PushResult.Status.ENQUEUED);
        assertThat(results.getFirst().taskId()).as("one task per key in a batch").isEqualTo(results.getLast().taskId());
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.task_outcome WHERE outcome = 2 AND task_id IN (" + ready + ", "
            + scheduled + ")")).isEqualTo(2);
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE task_id IN (" + running + ", " + other + ", "
            + results.getFirst().taskId() + ") AND topic_id = " + topic)).isEqualTo(3);
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE payload = 'last' AND topic_id = " + topic)).isEqualTo(1);
    }

    @Test
    void anAsynchronousPushChangesNoSettingOfTheCaller() throws SQLException {
        int topic = topic(TopicOptions.builder());
        try (Statement st = conn.createStatement()) {
            st.execute("SET synchronous_commit = on");
            engine.tasks.push(conn, topic, List.of(append("k")), false, new ArrayList<>());
            assertThat(TestDb.show(conn, "synchronous_commit")).isEqualTo("on");
            st.execute("RESET synchronous_commit");
        }
        try (Varde asynchronous = Varde.builder(ds).nodeName("async").migrateSchema(false).listenNotifications(false)
                .producerOnly().synchronousCommit(false)
                .internalTopic(InternalTopic.producerOnly("async", TestDb.STRING, TopicOptions.defaults())).build();
             Connection caller = ds.getConnection()) {
            asynchronous.start();
            caller.setAutoCommit(false);
            try (Statement st = caller.createStatement()) {
                st.execute("SET LOCAL synchronous_commit = on");
            }
            asynchronous.on(caller).push(TaskDraft.ofInternal("async", TestDb.STRING, "k", "v"));
            assertThat(TestDb.show(caller, "synchronous_commit")).isEqualTo("on");
            assertThat(TestDb.show(caller, "enable_seqscan")).isEqualTo("on");
            caller.rollback();
            caller.setAutoCommit(true);
        }
    }

    // ---- suspended tasks ----

    @Test
    void aResumedTaskRunsOnItsOwnWhenItsKeyWasPushedAgain() throws SQLException {
        int topic = topic(TopicOptions.builder());
        long suspended = push(topic, coalesce("k")).getFirst().taskId();
        assertThat(engine.admin().tasks(suspended).suspend("later")).isEqualTo(1);
        long pushedSince = push(topic, coalesce("k")).getFirst().taskId();
        assertThat(pushedSince).isNotEqualTo(suspended);

        assertThat(engine.admin().tasks(suspended).resume()).isEqualTo(1);
        assertThat(push(topic, coalesce("k")).getFirst()).isEqualTo(new PushResult(pushedSince, PushResult.Status.COALESCED));
        assertThat(claim(topic, 0, node(), 10)).extracting(ClaimedRow::taskId).containsExactly(suspended, pushedSince);
    }

    @Test
    void theNewestOfSeveralResumedTasksGoesOnCoalescing() throws SQLException {
        int topic = topic(TopicOptions.builder());
        long[] suspended = new long[3];
        for (int i = 0; i < suspended.length; i++) {
            suspended[i] = push(topic, coalesce("k")).getFirst().taskId();
            assertThat(engine.admin().tasks(suspended[i]).suspend("later")).isEqualTo(1);
        }
        assertThat(engine.admin().tasks(suspended).resume()).isEqualTo(3);
        assertThat(push(topic, coalesce("k")).getFirst()).isEqualTo(new PushResult(suspended[2], PushResult.Status.COALESCED));
        assertThat(claim(topic, 0, node(), 10)).hasSize(3);
    }

    // ---- schema ----

    @Test
    void theSchemaHasNoFunctionsAndItsIndexesAreReported() throws SQLException {
        assertThat(count("SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'varde'")).isZero();
        long indexes = count("SELECT count(*) FROM pg_indexes WHERE schemaname = 'varde' AND tablename = 'run_queue'");
        assertThat(engine.admin().cluster().indexStats()).hasSize((int) indexes)
            .allSatisfy(index -> {
                assertThat(index.valid()).isTrue();
                assertThat(index.estimatedBloat()).isBetween(0.0, 1.0);
            })
            .anySatisfy(index -> assertThat(index.name()).isEqualTo("run_queue_ready_idx"));
    }

    // ---- batches ----

    @Test
    void aMemberThatJoinsAndStartsWhileItsBatchIsCancelledIsAskedToStop() throws Exception {
        int topic = topic(TopicOptions.builder());
        long batch = engine.batchStore.create(conn, "import", null, null);
        long node = node();
        conn.setAutoCommit(false);
        EncodedPush member = new EncodedPush("k", "text", null, null, null, Insertion.APPEND, (short) 0, null, null,
            null, null, null, null, null, null, false, null, batch, true);
        long task = push(topic, member).getFirst().taskId();
        assertThat(claim(topic, 0, node, 1)).hasSize(1);
        CompletableFuture<Boolean> cancelling = CompletableFuture.supplyAsync(() -> engine.batches().cancel(batch));
        TestDb.awaitLockWait(ds);
        conn.commit();
        conn.setAutoCommit(true);
        assertThat(cancelling.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE cancel_requested_at IS NOT NULL AND task_id = " + task)).isEqualTo(1);
    }

    /** Deleting a topic while a batch push waits on task_batch must not double-count total_count/pending_count on retry. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = { false, true })
    void batchPushDoesNotDoubleCountWhenTopicIsDeletedDuringBatchJoin(boolean inCallerTransaction) throws Exception {
        String topicName = "batch-unjoin-" + inCallerTransaction;
        try (Varde varde = Varde.builder(ds).nodeName("n-unjoin-" + inCallerTransaction)
                .migrateSchema(false).listenNotifications(false).producerOnly()
                .internalTopic(InternalTopic.producerOnly(topicName, TestDb.STRING, TopicOptions.defaults()))
                .build()) {
            varde.start();
            long batch = varde.batches().create("unjoin-" + inCallerTransaction).open();
            TaskDraft<String> draft = TaskDraft.ofInternal(topicName, TestDb.STRING, "k1", "v").toBuilder().batch(batch).build();

            try (Connection blocker = ds.getConnection()) {
                blocker.setAutoCommit(false);
                try (Statement st = blocker.createStatement()) {
                    st.execute("SELECT 1 FROM varde.task_batch WHERE batch_id = " + batch + " FOR UPDATE");
                }
                CompletableFuture<PushResult> pushing = CompletableFuture.supplyAsync(() -> {
                    if (!inCallerTransaction) {
                        return varde.push(draft);
                    }
                    try (Connection caller = ds.getConnection()) {
                        caller.setAutoCommit(false);
                        PushResult res = varde.on(caller).push(draft);
                        caller.commit();
                        return res;
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                });
                TestDb.awaitLockWait(ds);
                TestDb.update(ds, "DELETE FROM varde.topic WHERE name = '" + topicName + "'");
                blocker.commit();
                PushResult pushed = pushing.get(10, TimeUnit.SECONDS);
                assertThat(pushed.taskId()).isPositive();
            }

            io.github.khopland.varde.BatchInfo info = varde.batches().get(batch).orElseThrow();
            assertThat(info.total()).as("total_count after missing-topic retry").isEqualTo(1);
            assertThat(info.pending()).as("pending_count after missing-topic retry").isEqualTo(1);
            assertThat(varde.batches().seal(batch)).isTrue();
            int topicId = (int) count("SELECT id FROM varde.topic WHERE name = '" + topicName + "'");
            long node = node();
            List<ClaimedRow> claimed = claim(topicId, 0, node, 1);
            assertThat(claimed).hasSize(1);
            settle(claimed.getFirst().taskId(), claimed.getFirst().claimToken(), 1, null);
            assertThat(engine.batchStore.complete(conn, List.of(batch)).tasks()).isEqualTo(1);
            io.github.khopland.varde.BatchInfo done = varde.batches().get(batch).orElseThrow();
            assertThat(done.state()).isEqualTo(io.github.khopland.varde.BatchInfo.State.COMPLETED);
            assertThat(done.pending()).isZero();
        }
    }

    // ---- one round trip ----

    @Test
    void pushesThatAStatementCanWriteTogether() {
        EncodedPush plain = append("a");
        EncodedPush once = deduplicated("a", "once", null);
        EncodedPush deb = debounced("a", "v", 1_000_000L, 5_000_000L);
        assertThat(TaskStore.isSingleStatement(List.of(plain, append("a")))).isTrue();
        assertThat(TaskStore.isSingleStatement(List.of(once, deduplicated("b", "once", null)))).isTrue();
        assertThat(TaskStore.isSingleStatement(List.of(once, deduplicated("b", "other", null))))
            .as("multiple distinct dedup keys need one transaction in case a subset retries").isFalse();
        assertThat(TaskStore.isSingleStatement(List.of(deb, debounced("b", "v", 1_000_000L, 5_000_000L)))).isTrue();
        assertThat(TaskStore.isSingleStatement(List.of(new EncodedPush("a", "text", null, null, null, Insertion.APPEND,
            (short) 0, null, null, null, null, null, null, null, null, false, null, 7L, false, null))))
            .as("a single batch push stays one round trip; missing-topic retries undo BATCH_JOIN").isTrue();
        assertThat(TaskStore.isSingleStatement(List.of(merging("a", null, NEXT)))).as("a merge reads the task first").isFalse();
        assertThat(TaskStore.isSingleStatement(List.of(plain, once))).as("the same identifier").isFalse();
        assertThat(TaskStore.isSingleStatement(List.of(coalesce("a"), deb))).as("coalesce then debounce on same identifier").isFalse();
        assertThat(TaskStore.isSingleStatement(List.of(once, deduplicated("b", "once", 1L)))).as("the same dedup key").isFalse();
    }

    /** Without waiting for the disk, if the topic says so, and also when some of the pushes meet a task that is there already. */
    @ParameterizedTest
    @CsvSource({ "plain, true", "plain, false", "dedup, true", "dedup, false", "merge, true", "merge, false" })
    void aPushWaitsForTheDiskOnlyIfItsTopicDoes(String kind, boolean synchronousCommit) throws SQLException {
        int topic = topic(TopicOptions.builder());
        List<EncodedPush> pushes = Stream.of("a", "b").map(key -> switch (kind) {
            case "dedup" -> deduplicated(key, key, null);
            case "merge" -> merging(key, null, NEXT);
            default -> append(key);
        }).toList();
        try (Connection own = ds.getConnection()) {
            List<String> sent = new ArrayList<>();
            JdbcProbe probe = new JdbcProbe();
            probe.before = sent::add;
            Connection probed = probe.wrap(own);
            List<PushResult> first = engine.tasks.push(probed, topic, pushes, synchronousCommit, new ArrayList<>());
            assertThat(sent).filteredOn(sql -> sql.contains("synchronous_commit")).hasSize(synchronousCommit ? 0 : 1);
            assertThat(first).extracting(PushResult::status).containsOnly(PushResult.Status.ENQUEUED);
            sent.clear();
            List<PushResult> again = engine.tasks.push(probed, topic, pushes, synchronousCommit, new ArrayList<>());
            assertThat(sent).filteredOn(sql -> sql.contains("synchronous_commit")).hasSize(synchronousCommit ? 0 : 1);
            if (!kind.equals("plain")) {
                assertThat(again).extracting(PushResult::taskId).isEqualTo(first.stream().map(PushResult::taskId).toList());
            }
        }
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + topic)).isEqualTo(kind.equals("plain") ? 4 : 2);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aCursorWaitsForTheDiskOnlyIfItsTopicDoes(boolean synchronousCommit) throws SQLException {
        int topic = topic(TopicOptions.builder());
        push(topic, append("k"));
        ClaimedRow row = claim(topic, 0, node(), 1).getFirst();
        List<String> sent = new ArrayList<>();
        JdbcProbe probe = new JdbcProbe();
        probe.before = sent::add;
        assertThat(engine.tasks.saveCursor(probe.wrap(conn), row.claim(), "half", synchronousCommit)).isTrue();
        assertThat(sent).filteredOn(sql -> sql.contains("synchronous_commit")).hasSize(synchronousCommit ? 0 : 1);
    }

    // ---- when the pushed tasks are due ----

    @Test
    void theEarliestOfThePushedTasksCounts() {
        TaskStore.PushWake wake = new TaskStore.PushWake();
        wake.record(false, Instant.EPOCH.plusSeconds(2));
        assertThat(wake.ready).isFalse();
        wake.record(true, Instant.EPOCH.plusSeconds(1));
        wake.record(false, Instant.EPOCH.plusSeconds(3));
        wake.record(false, null);
        assertThat(wake.ready).isTrue();
        assertThat(wake.dueAt).isEqualTo(Instant.EPOCH.plusSeconds(1));
    }

    /** The one that pushes can't know, because it depends on the task that is there already. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aPushThatJoinsATaskSaysWhenItIsDue(boolean merges) throws SQLException {
        int topic = topic(TopicOptions.builder());
        for (long delay : new long[] { 60_000_000L, 30_000_000L }) {
            TaskStore.PushWake wake = new TaskStore.PushWake();
            EncodedPush push = merges ? merging("k", delay, NEXT) : debounced("k", "v", delay, 600_000_000L);
            engine.tasks.push(conn, topic, List.of(push), true, new ArrayList<>(), wake);
            assertThat(wake.ready).isFalse();
            assertThat(wake.dueAt).isNotNull().isEqualTo(Instant.EPOCH.plus(
                count("SELECT extract(epoch FROM run_at) * 1000000 FROM varde.run_queue WHERE topic_id = " + topic), ChronoUnit.MICROS));
        }
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + topic)).isEqualTo(1);
    }

    // ---- pushes that merge ----

    @Test
    void mergesAreOneTransactionOfTheirOwn() throws SQLException {
        int topic = topic(TopicOptions.builder());
        JdbcProbe probe = new JdbcProbe();
        engine.tasks.push(probe.wrap(conn), topic, List.of(merging("a", null, NEXT), merging("b", null, NEXT)), true, new ArrayList<>());
        assertThat(probe.commits).hasValue(1);
        assertThat(conn.getAutoCommit()).isTrue();

        assertThatIllegalStateException().isThrownBy(() -> push(topic, merging("c", null, NEXT), merging("b", null, FAILS)));
        assertThat(conn.getAutoCommit()).isTrue();
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + topic)).as("nothing of a push that failed").isEqualTo(2);
    }

    @Test
    void mergesLeaveTheTransactionOfTheCallerOpen() throws SQLException {
        int topic = topic(TopicOptions.builder());
        conn.setAutoCommit(false);
        try {
            push(topic, append("the caller's"));
            JdbcProbe probe = new JdbcProbe();
            engine.tasks.push(probe.wrap(conn), topic, List.of(merging("a", null, NEXT)), true, new ArrayList<>());
            assertThat(probe.commits).hasValue(0);
            assertThatIllegalStateException().isThrownBy(() -> push(topic, merging("a", null, FAILS)));
            assertThat(conn.getAutoCommit()).isFalse();
            assertThat(engine.db.sql(Sql.load("task/coalesce_lock")).set("topic", topic).set("identifier", "a").list(conn, _ -> true))
                .as("what the caller has done so far is still there").hasSize(1);
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + topic)).isZero();
    }

    @Test
    void aMergeThatLosesItsConnectionStillSaysWhatWentWrong() throws SQLException {
        int topic = topic(TopicOptions.builder());
        push(topic, coalesce("k"));
        try (Connection own = ds.getConnection()) {
            EncodedPush push = merging("k", null, (_, _) -> {
                try {
                    own.close();
                } catch (SQLException e) {
                    throw new AssertionError(e);
                }
                throw new IllegalStateException("can't merge");
            });
            assertThatIllegalStateException().isThrownBy(() -> engine.tasks.push(own, topic, List.of(push), true, new ArrayList<>()))
                .withMessage("can't merge")
                .satisfies(e -> assertThat(e.getSuppressed()).singleElement().isInstanceOf(SQLException.class));
        }
    }

    @Test
    void aMergeNoticesThatItsTopicIsGone() throws SQLException {
        int topic = topic(TopicOptions.builder());
        push(topic, coalesce("k"));
        assertThatExceptionOfType(TaskStore.MissingTopicException.class).isThrownBy(() -> push(topic, merging("k", null, (_, _) -> {
            try {
                TestDb.update(ds, "DELETE FROM varde.topic WHERE id = " + topic);
            } catch (SQLException e) {
                throw new AssertionError(e);
            }
            return null;
        })));
    }

    /** Also when a later one could be written together with one before it. */
    @Test
    void theFirstOfSeveralPushesWithADedupKeyIsKept() throws SQLException {
        int topic = topic(TopicOptions.builder());
        long batch = engine.batchStore.create(conn, "import", null, null);
        List<PushResult> pushed = push(topic, deduplicated("a", "other", null), deduplicated("b", "same", batch), deduplicated("c", "same", null));
        assertThat(pushed).extracting(PushResult::status)
            .containsExactly(PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED, PushResult.Status.DEDUPLICATED);
        assertThat(pushed.get(2).taskId()).isEqualTo(pushed.get(1).taskId());
    }

    @Test
    void onlyTopicsWithChangedTasksAreWoken() {
        TaskStore.Effect sum = TaskStore.Effect.of(List.of(new TaskStore.Effect(0, Set.of(7), List.of(3L)),
            new TaskStore.Effect(2, Set.of(8), List.of(3L)), new TaskStore.Effect(1, Set.of(9), List.of(3L))));
        assertThat(sum).isEqualTo(new TaskStore.Effect(3, Set.of(8, 9), List.of(3L)));
    }

    @ParameterizedTest
    @CsvSource({ "1, 1, 256", "1, 500, 256", "2, 1, 16", "2, 100, 200" })
    void howManyKeysAClaimLooksAt(int ordering, int limit, int keys) {
        assertThat(new TaskStore.Claim(1, ordering, false, 1, limit, "").visit()).isEqualTo(keys);
    }

    /** The next one goes on from there, or else a key that gets tasks all the time would keep the others waiting. */
    @Test
    void aFullClaimDoesNotStartOver() throws SQLException {
        int topic = topic(TopicOptions.builder().ordering(Ordering.FAIR));
        push(topic, append("k"), append("k"));
        TaskStore.Committed full = engine.tasks.commit(conn, List.of(), new TaskStore.Claim(topic, 2, false, node(), 2, ""), true);
        assertThat(full.claimed()).hasSize(2);
        assertThat(full.wrapped()).isFalse();
        assertThat(full.cursor()).isEqualTo("k");
        TaskStore.Committed rest = engine.tasks.commit(conn, List.of(), new TaskStore.Claim(topic, 2, false, node(), 2, "k"), true);
        assertThat(rest.claimed()).isEmpty();
        assertThat(rest.wrapped()).isTrue();
        assertThat(rest.cursor()).isEmpty();
    }

    /** Tasks with a priority do not depend on the cursor, so they can fill a claim that passed no key. */
    @Test
    void aFullClaimThatPassedNoKeyStartsOver() throws SQLException {
        int topic = topic(TopicOptions.builder().ordering(Ordering.FAIR));
        push(topic, prioritized("k"), prioritized("k"), prioritized("k"));
        TaskStore.Committed full = engine.tasks.commit(conn, List.of(), new TaskStore.Claim(topic, 2, false, node(), 2, "k"), true);
        assertThat(full.claimed()).hasSize(2);
        assertThat(full.wrapped()).isTrue();
        assertThat(full.cursor()).isEmpty();
    }

    /** A node that lost a task and got it back may commit both attempts at once. */
    @ParameterizedTest
    @CsvSource({ "1, 2", "2, 1" })
    void theLatestClaimOfATaskCounts(int first, int second) throws SQLException {
        int topic = topic(TopicOptions.builder());
        long task = push(topic, append("k")).getFirst().taskId();
        long node = node();
        claim(topic, 0, node, 1);
        settle(task, 1, -2, 0L);
        assertThat(claim(topic, 0, node, 1)).hasSize(1);
        Instant created = Instant.EPOCH.plus(count("SELECT extract(epoch FROM created_at) * 1000000 FROM varde.run_queue WHERE task_id = " + task),
            ChronoUnit.MICROS);
        List<TaskStore.Decided> both = IntStream.of(first, second).mapToObj(claims ->
            new TaskStore.Decided(new TaskStore.Held(task, node, claims, created), (short) 1, null, null, null, true)).toList();
        assertThat(engine.tasks.commit(conn, both, null, true).settled()).containsOnlyKeys(task);
        assertThat(count("SELECT count(*) FROM varde.run_queue WHERE task_id = " + task)).isZero();
    }

    /** They would hold for the caller's own statements. */
    @Test
    void aClaimInATransactionChangesNoPlannerSettings() throws SQLException {
        int topic = topic(TopicOptions.builder());
        push(topic, append("k"));
        long node = node();
        String before = TestDb.show(conn, "plan_cache_mode") + TestDb.show(conn, "enable_seqscan");
        conn.setAutoCommit(false);
        try {
            assertThat(claim(topic, 0, node, 1)).hasSize(1);
            assertThat(TestDb.show(conn, "plan_cache_mode") + TestDb.show(conn, "enable_seqscan")).isEqualTo(before);
        } finally {
            conn.rollback();
            conn.setAutoCommit(true);
        }
    }

    // ---- helpers ----

    private String text(String sql) throws SQLException {
        try (Statement statement = conn.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private int topic(TopicOptions.Builder options) throws SQLException {
        return engine.topicStore.ensure(conn, "store-" + topics++, options.build());
    }

    private long node() throws SQLException {
        return engine.db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", 600_000L).list(conn, rs -> rs.getLong(1)).getFirst();
    }

    private List<PushResult> push(int topic, EncodedPush... pushes) throws SQLException {
        return engine.tasks.push(conn, topic, Arrays.asList(pushes), true, new ArrayList<>());
    }

    private static EncodedPush append(String key) {
        return EncodedPush.plain(key, "text", key.getBytes(StandardCharsets.UTF_8), null, null);
    }

    private static EncodedPush prioritized(String key) {
        return new EncodedPush(key, "text", null, null, null, Insertion.APPEND, (short) 1, null, null, null, null, null, null, null, null,
            false, null, null, false);
    }

    private static EncodedPush coalesce(String key) {
        return encoded(key, "v", Insertion.COALESCE, null);
    }

    private static final EncodedPush.PayloadMerger NEXT = (_, _) -> "next".getBytes(StandardCharsets.UTF_8);
    private static final EncodedPush.PayloadMerger FAILS = (_, _) -> {
        throw new IllegalStateException("can't merge");
    };

    private static EncodedPush merging(String key, @Nullable Long delayMicros, EncodedPush.PayloadMerger merger) {
        return new EncodedPush(key, "text", key.getBytes(StandardCharsets.UTF_8), null, null, Insertion.COALESCE, (short) 0,
            null, null, null, delayMicros, null, null, null, null, false, null, null, false, merger);
    }

    private static EncodedPush debounced(String key, String payload, long quietMicros, long maxWaitMicros) {
        return new EncodedPush(key, "text", payload.getBytes(StandardCharsets.UTF_8), null, null, Insertion.COALESCE, (short) 0,
            null, null, null, quietMicros, maxWaitMicros, null, null, null, false, null, null, false);
    }

    private static EncodedPush deduplicated(String key, String dedupKey, @Nullable Long batch) {
        return new EncodedPush(key, "text", null, null, null, Insertion.APPEND, (short) 0, dedupKey, null,
            null, null, null, null, null, null, false, null, batch, false);
    }

    private static EncodedPush encoded(String key, String payload, Insertion insertion, @Nullable Long delayMicros) {
        return new EncodedPush(key, "text", payload.getBytes(StandardCharsets.UTF_8), null, null, insertion, (short) 0, null, null,
            null, delayMicros, null, null, null, null, false, null, null, false);
    }

    private List<ClaimedRow> claim(int topic, int ordering, long node, int limit) throws SQLException {
        String front = ordering == 0 ? Long.toString(Long.MIN_VALUE) : "";
        return engine.tasks.commit(conn, List.of(), new TaskStore.Claim(topic, ordering, true, node, limit, front), true).claimed();
    }

    private void settle(long task, int claims, int kind, @Nullable Long delayMicros) throws SQLException {
        Instant created = Instant.EPOCH.plus(count("SELECT extract(epoch FROM created_at) * 1000000 FROM varde.run_queue WHERE task_id = " + task),
            ChronoUnit.MICROS);
        long node = count("SELECT node_id FROM varde.run_queue WHERE task_id = " + task);
        TaskStore.Decided decided = new TaskStore.Decided(new TaskStore.Held(task, node, claims, created), kind, kind == 1 ? null : "why", delayMicros);
        assertThat(engine.tasks.commit(conn, List.of(decided), null, true).settled()).hasSize(1);
    }

    private static long count(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private static String text(byte @Nullable [] payload) {
        return payload == null ? "" : new String(payload, StandardCharsets.UTF_8);
    }
}
