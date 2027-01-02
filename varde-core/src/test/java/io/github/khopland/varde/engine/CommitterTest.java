package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What a commit does besides writing down how a task ended, and what it does when it fails. */
class CommitterTest {

    private static final Duration HOUR = Duration.ofHours(1);

    private static HikariDataSource ds;

    private final JdbcProbe probe = new JdbcProbe();
    private final BlockingQueue<TaskEvent.Outcome> outcomes = new LinkedBlockingQueue<>();
    private final BlockingQueue<String> scopes = new LinkedBlockingQueue<>();
    private final BlockingQueue<String> pushed = new LinkedBlockingQueue<>();

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(20);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private final VardeObserver observer = new VardeObserver() {
        @Override
        public PushScope openPushScope(String topic) {
            return topic.equals("next") ? new FollowUp() : PushScope.NOOP;
        }

        @Override
        public void onEvent(TaskEvent event) {
            if (event instanceof TaskEvent.Outcome outcome) {
                outcomes.add(outcome);
            } else if (event instanceof TaskEvent.Pushed push) {
                pushed.add(push.identifier());
            }
        }
    };

    private final class FollowUp implements VardeObserver.PushScope {
        @Override
        public Map<String, String> systemMeta() {
            return Map.of();
        }

        @Override
        public void onError(Throwable error) {
            scopes.add(String.valueOf(error.getMessage()));
        }

        @Override
        public void close() {
            scopes.add("closed");
        }
    }

    private static TopicOptions options(UnaryOperator<TopicOptions.Builder> more) {
        return more.apply(TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().withBackoff(HOUR, HOUR))).build();
    }

    private Varde.Builder node(DataSource source, String topic, TopicOptions options, TaskHandler<String> handler) {
        return Varde.builder(source).nodeName("n").migrateSchema(false).listenNotifications(false).observer(observer)
            .heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(30))
            .internalTopic(InternalTopic.of(topic, TestDb.STRING, options, handler));
    }

    private VardeEngine start(String topic, TopicOptions options, TaskHandler<String> handler) {
        VardeEngine varde = (VardeEngine) node(probe.wrap(ds), topic, options, handler).build();
        varde.start();
        return varde;
    }

    private static TaskDraft<String> draft(String topic, String key) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, key, "v");
    }

    private TaskEvent.Outcome next() throws InterruptedException {
        TaskEvent.Outcome outcome = outcomes.poll(20, TimeUnit.SECONDS);
        assertThat(outcome).as("an outcome").isNotNull();
        return outcome;
    }

    private static boolean isCommit(String sql) {
        return !HotPathTest.isClaim(sql) && (sql.contains("DELETE FROM varde.run_queue") || sql.contains("picked"));
    }

    @Test
    void theScopeOfAFollowUpEndsWithTheTasksCommit() throws Exception {
        try (VardeEngine varde = start("scopes", options(o -> o), task -> {
            task.push(draft("next", task.identifier()));
            assertThat(scopes).as("open until the commit").isEmpty();
            if (task.identifier().equals("fails")) {
                throw new IllegalStateException("after the push");
            }
            return Decision.success();
        })) {
            varde.push(draft("scopes", "works"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            varde.push(draft("other", "k")); // whatever the worker still does to the task, it does before the next one
            assertThat(scopes.poll(20, TimeUnit.SECONDS)).isEqualTo("closed");
            varde.push(draft("scopes", "fails"));
            assertThat(next()).isInstanceOf(TaskEvent.Retried.class);
            assertThat(scopes.poll(20, TimeUnit.SECONDS)).isEqualTo("Staged push was not committed");
            assertThat(scopes.poll(20, TimeUnit.SECONDS)).isEqualTo("closed");
            assertThat(scopes).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aHookThatRunsAgainPushesOnce(boolean handlerPushes) throws Exception {
        String topic = "hook-again-" + handlerPushes;
        String key = "from the hook, " + handlerPushes;
        String handlers = "from the handler, " + handlerPushes;
        AtomicInteger hooks = new AtomicInteger();
        AtomicReference<Thread> committing = new AtomicReference<>(); // housekeeping and the push of the task insert as well
        probe.after = sql -> {
            if (Thread.currentThread() == committing.get() && hooks.get() == 1 && sql.contains("INSERT INTO varde.")) {
                hooks.incrementAndGet();
                throw new SQLException("could not serialize access", "40001");
            }
        };
        try (VardeEngine varde = start(topic, options(o -> o), task -> {
            if (handlerPushes) {
                task.push(draft("next", handlers));
            }
            task.onCommit(_ -> {
                committing.set(Thread.currentThread());
                hooks.incrementAndGet();
                task.push(draft("next", key));
            });
            return Decision.success();
        })) {
            varde.push(draft(topic, "k"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(hooks).as("two attempts, and the failure between them").hasValue(3);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE identifier = '" + key + "'")).isEqualTo(1);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE identifier = '" + handlers + "'"))
                .isEqualTo(handlerPushes ? 1 : 0);
            assertThat(scopes).containsExactlyInAnyOrderElementsOf(handlerPushes
                ? List.of("Staged push rolled back", "closed", "closed", "closed") : List.of("Staged push rolled back", "closed", "closed"));
        }
    }

    /** What the JVM itself throws says nothing about the task. */
    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    void aHookThatRunsOutOfMemoryUsesUpNoAttempt(int batchSize) throws Exception {
        String topic = "memory-" + batchSize;
        TopicOptions options = options(o -> o.batchSize(batchSize).retryPolicy(RetryPolicy.none()));
        AtomicBoolean fails = new AtomicBoolean(true);
        List<Long> ids = TestDb.seed(ds, topic, options, batchSize == 1 ? new String[] { "k" } : new String[] { "k", "other" });
        try (VardeEngine varde = start(topic, options, task -> {
            task.onCommit(_ -> {
                if (task.identifier().equals("k") && fails.getAndSet(false)) {
                    throw new OutOfMemoryError("simulated");
                }
            });
            return Decision.success();
        })) {
            TestDb.await(() -> outcomes.stream().filter(TaskEvent.Completed.class::isInstance).count() == batchSize);
            assertThat(outcomes).noneMatch(outcome -> outcome instanceof TaskEvent.DeadLettered || outcome instanceof TaskEvent.Retried);
            assertThat(fails).isFalse();
            assertThat(varde.admin().attemptErrors(ids.getFirst())).isEmpty();
        }
    }

    /** Two nodes may find the same key free. The unique index lets one of them have it, and the other just looks again. */
    @Test
    void aClaimThatAnotherNodeWasFasterWithIsNoFailure() throws Exception {
        AtomicBoolean loses = new AtomicBoolean(true);
        probe.before = sql -> {
            if (HotPathTest.isClaim(sql) && loses.getAndSet(false)) {
                throw new SQLException("duplicate key value violates unique constraint", "23505");
            }
        };
        TopicOptions options = options(o -> o.ordering(Ordering.SINGULAR).pollInterval(HOUR));
        TestDb.seed(ds, "race", options, "k");
        try (CapturedLog log = new CapturedLog(); VardeEngine _ = start("race", options, _ -> Decision.success())) {
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(log.lines("Worker on topic")).isEmpty();
        }
    }

    /** The connection may have failed after the claim, and then the database holds a task for this node that it doesn't know of. */
    @ParameterizedTest
    @ValueSource(strings = { "XX000", "23505" })
    void theNodeLooksForTasksThatAFailedCommitMayHaveClaimed(String state) throws Exception {
        String topic = "suspect-" + state;
        AtomicBoolean fails = new AtomicBoolean();
        probe.before = sql -> {
            if (HotPathTest.isClaim(sql) && fails.getAndSet(false)) {
                throw new SQLException("the claim is to blame", state);
            }
        };
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        try (VardeEngine varde = (VardeEngine) node(probe.wrap(ds), topic, options(o -> o), _ -> {
            ref.get().lease.suspectLost = false;
            fails.set(true);
            return Decision.success();
        }).heartbeatInterval(HOUR).nodeLease(Duration.ofHours(3)).build()) {
            ref.set(varde);
            varde.start();
            varde.push(draft(topic, "k"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(fails).isFalse();
            assertThat(varde.lease.suspectLost).as("unless another node was faster").isEqualTo(!state.equals("23505"));
        }
    }

    /** Another slot, of any topic, may lose the answer to its claim just as this one loses a race. */
    @Test
    void aLostRaceDoesNotHideTheLostClaimOfAnotherSlot() throws Exception {
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        AtomicBoolean fails = new AtomicBoolean();
        AtomicBoolean otherFailed = new AtomicBoolean();
        probe.before = sql -> {
            if (HotPathTest.isClaim(sql) && fails.getAndSet(false)) {
                throw new SQLException("duplicate key value violates unique constraint") {
                    @Override
                    public String getSQLState() {
                        // While the slot finds out whether it was a race
                        if (StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getMethodName().equals("lostRace")))) {
                            ref.get().lease.suspectLost = true;
                            otherFailed.set(true);
                        }
                        return "23505";
                    }
                };
            }
        };
        try (VardeEngine varde = (VardeEngine) node(probe.wrap(ds), "race-and-loss", options(o -> o), _ -> {
            ref.get().lease.suspectLost = false;
            fails.set(true);
            return Decision.success();
        }).heartbeatInterval(HOUR).nodeLease(Duration.ofHours(3)).build()) {
            ref.set(varde);
            varde.start();
            varde.push(draft("race-and-loss", "k"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(otherFailed).isTrue();
            assertThat(varde.lease.suspectLost).isTrue();
        }
    }

    @Test
    void aFifthRoundTripWaitsForOneOfTheOthers() throws Exception {
        AtomicInteger claims = new AtomicInteger();
        CountDownLatch go = new CountDownLatch(1);
        try (VardeEngine varde = start("round-trips", options(o -> o.ordering(Ordering.SINGULAR).pollInterval(HOUR)), _ -> Decision.success())) {
            TopicWorker<?> worker = varde.workers.get(varde.topicIds.get("round-trips"));
            TestDb.await(() -> !worker.isBusy());
            probe.before = sql -> {
                if (HotPathTest.isClaim(sql)) {
                    claims.incrementAndGet();
                    assertThat(go.await(20, TimeUnit.SECONDS)).isTrue();
                }
            };
            Committer<?> committer = new Committer<>(varde, worker);
            List<Thread> slots = IntStream.range(0, 5).mapToObj(_ -> new Thread(() -> committer.turn(List.of(), null, 1))).toList();
            slots.subList(0, 4).forEach(Thread::start);
            TestDb.await(() -> claims.get() == 4);
            slots.getLast().start();
            TestDb.await(() -> claims.get() == 5 || slots.getLast().getState() == Thread.State.WAITING);
            assertThat(claims).hasValue(4);
            go.countDown();
            for (Thread slot : slots) {
                assertThat(slot.join(Duration.ofSeconds(20))).isTrue();
            }
            assertThat(claims).as("the fifth got its turn").hasValue(5);
        }
    }

    /** Slots share round trips, and with them how those fail. */
    @Test
    void noSlotIsLostWhenSharedClaimsFail() throws Exception {
        int slots = 16;
        AtomicInteger claims = new AtomicInteger();
        probe.before = sql -> {
            if (HotPathTest.isClaim(sql)) {
                Thread.sleep(20); // as over a slow network, so that slots wait for each other
                if (claims.incrementAndGet() <= 20) {
                    throw new SQLException("the claim is to blame", "XX000");
                }
            }
        };
        TopicOptions options = options(o -> o.concurrency(slots).batchSize(1).pollInterval(Duration.ofMillis(5)));
        TestDb.seed(ds, "shared-failure", options, IntStream.range(0, slots).mapToObj(i -> "k" + i).toArray(String[]::new));
        CountDownLatch all = new CountDownLatch(slots);
        try (CapturedLog log = new CapturedLog(); VardeEngine _ = start("shared-failure", options, _ -> {
            all.countDown();
            return all.await(20, TimeUnit.SECONDS) ? Decision.success() : Decision.deadLetter(new IllegalStateException("a slot is gone"));
        })) {
            for (int i = 0; i < slots; i++) {
                assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            }
            assertThat(log.lines("Worker on topic shared-failure failed")).as("more slots than claims").hasSizeGreaterThan(20)
                .allSatisfy(line -> assertThat(line).contains("failed: io.github.khopland.varde.VardeException: ", "the claim is to blame"));
        }
    }

    /** Where a poll starts to look, and what the claims learn from it. */
    @Test
    void aPollLooksWhereTheClaimsOfItsOrderingAre() {
        long[] nanos = { 1_000 };
        FifoCursor fifo = new FifoCursor(() -> nanos[0]);
        KeyedCursor keyed = new KeyedCursor(() -> nanos[0]);
        try (VardeEngine varde = start("cursors", options(o -> o.pollInterval(HOUR)), _ -> Decision.success())) {
            TopicWorker<?> worker = varde.workers.get(varde.topicIds.get("cursors"));
            Committer<?> committer = new Committer<>(varde, worker, fifo, keyed);
            assertThat(committer.startPoll()).isEqualTo(Long.MIN_VALUE);
            fifo.claimed(Long.MIN_VALUE, List.of(row(5)), 10);
            assertThat(committer.startPoll()).isEqualTo(5);
            committer.startOver();
            assertThat(committer.startPoll()).isEqualTo(Long.MIN_VALUE);
            committer.polled(Long.MIN_VALUE, false);
            assertThat(committer.startPoll()).as("it found nothing").isEqualTo(5);
            committer.polled(5, true);
            assertThat(committer.startPoll()).as("it found a task that the next claim finds too").isEqualTo(5);
            committer.polled(Long.MIN_VALUE, true);
            assertThat(committer.startPoll()).as("it may have found a task before 5").isEqualTo(Long.MIN_VALUE);

            for (int i = 0; i < 3; i++) { // now claims on keys count as slow
                keyed.claimed(new TaskStore.Claim(worker.topicId, 1, false, varde.nodeId(), 1, ""),
                    new TaskStore.Committed(Map.of(), List.of(), "", true, HOUR.toNanos(), null));
            }
            keyed.startPoll(); // looks at all, and nobody else does for a while
            assertThat(committer.nanosUntilStartOver()).isEqualTo(FifoCursor.START_OVER_NANOS);
            worker.ordering = Codes.of(Ordering.SINGULAR);
            assertThat(committer.nanosUntilStartOver()).isEqualTo(Duration.ofSeconds(10).toNanos());
            committer.polled(KeyedCursor.ALL, true);
            assertThat(committer.nanosUntilStartOver()).as("the next claim looks at all").isEqualTo(FifoCursor.START_OVER_NANOS);
            assertThat(committer.startPoll()).isEqualTo(KeyedCursor.ALL);
            assertThat(committer.nanosUntilStartOver()).as("the poll does so instead").isEqualTo(Duration.ofSeconds(10).toNanos());
        }
    }

    private static ClaimedRow row(long id) {
        return new ClaimedRow(id, 1, Instant.EPOCH, "k", 1, 0, (short) 0, "txt", null, Map.of(), Map.of(), null, null, null, true);
    }

    /** Postgres may refuse a commit at its very end, and take it the second time. */
    @Test
    void aFollowUpIsAnnouncedOnceWhenTheCommitRunsAgain() throws Exception {
        TestDb.update(ds, "CREATE TABLE ends (k text)");
        TestDb.update(ds, "CREATE SEQUENCE attempts");
        TestDb.update(ds, "CREATE FUNCTION first_fails() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('attempts') = 1 THEN "
            + "RAISE EXCEPTION 'could not serialize access' USING ERRCODE = '40001'; END IF; RETURN NULL; END $$");
        TestDb.update(ds, "CREATE CONSTRAINT TRIGGER ends AFTER INSERT ON ends DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
            + "EXECUTE FUNCTION first_fails()");
        try (VardeEngine varde = start("announces", options(o -> o), task -> {
            task.push(draft("next", "announced"));
            task.onCommit(conn -> {
                try (Statement st = conn.createStatement()) {
                    st.execute("INSERT INTO ends VALUES ('k')");
                }
            });
            return Decision.success();
        })) {
            varde.push(draft("announces", "k"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(TestDb.query(ds, "SELECT nextval('attempts')")).as("the commit ran twice").isEqualTo(3);
            assertThat(pushed.stream().filter("announced"::equals)).hasSize(1);
        }
    }

    /**
     * The connection breaks as a cursor is committed, and the handler goes on. Whether Postgres got the COMMIT or not, what the
     * task had staged is done once.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aHandlerThatGoesOnAfterALostCommitDoesNothingTwice(boolean committed) throws Exception {
        String topic = "lost-answer-" + committed;
        TestDb.update(ds, "CREATE TABLE IF NOT EXISTS chunks (k text)");
        ThreadLocal<Boolean> breaks = ThreadLocal.withInitial(() -> false);
        probe.after = sql -> {
            if (!committed && breaks.get() && sql.contains("INSERT INTO varde.run_queue")) { // the last statement before the commit
                breaks.remove();
                probe.connection.get().unwrap(Connection.class).close();
            }
        };
        probe.onCommit = _ -> {
            if (breaks.get()) {
                breaks.remove();
                throw new SQLException("the answer got lost", "08006");
            }
        };
        List<String> refused = new CopyOnWriteArrayList<>();
        List<String> cursors = new CopyOnWriteArrayList<>();
        RetryPolicy soon = RetryPolicy.standard().withBackoff(Duration.ofMillis(10), Duration.ofMillis(10));
        try (VardeEngine varde = start(topic, options(o -> o.retryPolicy(soon)), task -> {
            cursors.add(String.valueOf(task.cursor()));
            if (task.cursor() != null) {
                return Decision.success();
            }
            task.onCommit(conn -> {
                try (Statement st = conn.createStatement()) {
                    st.execute("INSERT INTO chunks VALUES ('" + topic + "')");
                }
            });
            task.push(draft("next", topic));
            breaks.set(task.failures() == 0);
            for (String cursor : List.of("1", "2")) {
                try {
                    task.saveCursor(cursor);
                    break;
                } catch (VardeException e) {
                    refused.add(cursor);
                }
            }
            return Decision.success();
        })) {
            varde.push(draft(topic, "k"));
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Retried.class,
                retried -> assertThat(retried.error()).hasMessageContaining("before Postgres said whether"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(refused).containsExactly("1", "2");
            assertThat(cursors).containsExactly("null", committed ? "1" : "null");
            assertThat(TestDb.query(ds, "SELECT count(*) FROM chunks WHERE k = '" + topic + "'")).isOne();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE identifier = '" + topic + "'")).isOne();
        }
    }

    /** A cursor alone can be saved again without harm. */
    @Test
    void aHandlerMayGoOnAfterALostCommitOfNothingButTheCursor() throws Exception {
        AtomicInteger commits = new AtomicInteger();
        ThreadLocal<Boolean> breaks = ThreadLocal.withInitial(() -> false);
        probe.onCommit = _ -> {
            if (breaks.get() && commits.incrementAndGet() == 1) {
                throw new SQLException("the answer got lost", "08006");
            }
        };
        try (VardeEngine varde = start("lost-cursor", options(o -> o), task -> {
            breaks.set(true);
            try {
                task.saveCursor("1");
            } catch (VardeException e) {
                task.saveCursor("2");
            }
            breaks.remove();
            return Decision.success();
        })) {
            varde.push(draft("lost-cursor", "k"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(commits).hasValue(2);
        }
    }

    /** Whoever pushes another task tells this node. So a claim that comes with the commit would only cost something. */
    @Test
    void aNodeThatHasEveryTaskCommitsWithoutAClaim() throws Exception {
        AtomicInteger claims = new AtomicInteger();
        TopicOptions options = options(o -> o.batchSize(2).pollInterval(HOUR).listeningPollInterval(HOUR));
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).observer(observer)
                .internalTopic(InternalTopic.batch("all", TestDb.STRING, options, _ -> {
                    claims.set(0);
                    return Map.of();
                })).build()) {
            probe.before = sql -> claims.addAndGet(HotPathTest.isClaim(sql) ? 1 : 0);
            varde.start();
            TopicWorker<?> worker = varde.workers.get(varde.topicIds.get("all"));
            TestDb.await(() -> varde.isListening() && !worker.isBusy());
            int tries = 0;
            do { // a late wake-up, from when it began to listen, brings a claim
                worker.startOver(); // or else the claim may go by some tasks, and the node has to look once more
                varde.push(draft("all", "k"));
                assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
                TestDb.await(() -> !worker.isBusy());
            } while (claims.get() > 0 && ++tries < 5);
            assertThat(claims).hasValue(0);
        }
    }

    /** A crash of Postgres may undo a claim that did not wait for the disk. That matters where two runs at once break a promise. */
    @Test
    void onlyClaimsThatLimitAKeyWaitForTheDisk() throws Exception {
        TestDb.update(ds, "CREATE TABLE waits (topic_id int, waits text)");
        TestDb.update(ds, "CREATE FUNCTION waits() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            + "INSERT INTO waits VALUES (NEW.topic_id, current_setting('synchronous_commit')); RETURN NULL; END $$");
        TestDb.update(ds, "CREATE TRIGGER waits AFTER UPDATE ON varde.run_queue FOR EACH ROW WHEN (NEW.node_id IS NOT NULL) "
            + "EXECUTE FUNCTION waits()");
        ds = TestDb.waitingForTheDisk(ds);
        try {
            assertThat(waitsForTheDisk("disk-fifo", options(o -> o))).isFalse();
            assertThat(waitsForTheDisk("disk-fair", options(o -> o.ordering(Ordering.FAIR)))).isFalse();
            assertThat(waitsForTheDisk("disk-limit", options(o -> o.ordering(Ordering.FAIR).maxConcurrencyPerKey(1)))).isTrue();
            assertThat(waitsForTheDisk("disk-singular", options(o -> o.ordering(Ordering.SINGULAR)))).isTrue();
            assertThat(waitsForTheDisk("disk-careless", options(o -> o.ordering(Ordering.SINGULAR).synchronousCommit(false)))).isFalse();
        } finally {
            TestDb.update(ds, "DROP TRIGGER waits ON varde.run_queue");
        }
    }

    private boolean waitsForTheDisk(String topic, TopicOptions options) throws Exception {
        try (VardeEngine varde = start(topic, options, _ -> Decision.success())) {
            varde.push(draft(topic, "k"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            String from = " FROM waits WHERE topic_id = (SELECT id FROM varde.topic WHERE name = '" + topic + "')";
            assertThat(TestDb.query(ds, "SELECT count(*)" + from)).isEqualTo(1);
            return TestDb.query(ds, "SELECT count(*)" + from + " AND waits = 'on'") == 1;
        }
    }

    @Test
    void aRetryThatIsDueBeforeTheOthersOfItsBatchIsNotLate() throws Exception {
        TopicOptions options = options(o -> o.concurrency(3).batchSize(3).pollInterval(HOUR));
        AtomicInteger soon = new AtomicInteger();
        IllegalStateException no = new IllegalStateException("no");
        try (VardeEngine varde = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false)
                .observer(observer).internalTopic(InternalTopic.batch("due", TestDb.STRING, options, tasks -> tasks.stream().collect(
                    Collectors.toMap(Task::id, task -> !task.identifier().equals("soon") ? Decision.retryAfter(HOUR, no)
                        : soon.incrementAndGet() > 1 ? Decision.success() : Decision.retryAfter(Duration.ofMillis(200), no)))))
                .build()) {
            varde.start();
            TestDb.await(() -> !varde.workers.get(varde.topicIds.get("due")).isBusy());
            varde.pushAll(List.of(draft("due", "late"), draft("due", "soon"), draft("due", "later")));
            for (int i = 0; i < 3; i++) {
                assertThat(next()).isInstanceOf(TaskEvent.Retried.class);
            }
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Completed.class, c -> assertThat(c.run().identifier()).isEqualTo("soon"));
        }
    }

    @Test
    void whoeverLosesATaskIsToldWhy() throws Exception {
        AtomicReference<String> how = new AtomicReference<>("taken");
        AtomicBoolean refuse = new AtomicBoolean();
        probe.before = sql -> {
            if (isCommit(sql) && refuse.getAndSet(false)) {
                throw new SQLException("the commit is to blame", "XX000");
            }
        };
        TopicOptions options = options(o -> o);
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = start("lost", options, task -> {
            switch (how.getAndSet("works")) {
                case "taken" -> TestDb.update(ds, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + task.id());
                case "refused" -> task.onCommit(_ -> {
                    refuse.set(true);
                    throw new IllegalStateException("the hook failed first");
                });
                default -> { }
            }
            return Decision.success();
        })) {
            varde.push(draft("lost", "k"));
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.LostClaim.class, lost ->
                assertThat(lost.cause()).hasMessageContaining("is no longer owned by this node"));
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);

            how.set("refused");
            varde.push(draft("lost", "k"));
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.LostClaim.class, lost -> {
                assertThat(lost.cause()).hasMessageContaining("the commit is to blame");
                assertThat(lost.cause().getSuppressed()).as("why there was a second commit").singleElement()
                    .satisfies(e -> assertThat(e).hasMessageContaining("the hook failed first"));
            });
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(log.lines("Worker on topic lost failed", "the commit is to blame")).singleElement()
                .satisfies(line -> assertThat(line).containsOnlyOnce("VardeException"));
        }
    }

    /** The node still counts the task among those that run here when it finds out, so that look does not see it. */
    @Test
    void aTaskThatLostItsClaimRunsAgainWhenAHeartbeatComesRightThen() throws Exception {
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        AtomicInteger runs = new AtomicInteger();
        VardeObserver beats = new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.LostClaim) {
                    ref.get().lease.heartbeat();
                }
            }
        };
        TestDb.seed(ds, "beat", options(o -> o), "k");
        try (VardeEngine varde = (VardeEngine) node(ds, "beat", options(o -> o), task -> {
            if (runs.incrementAndGet() == 1) {
                TestDb.update(ds, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + task.id());
            }
            return Decision.success();
        }).observer(beats).build()) {
            ref.set(varde);
            varde.start();
            assertThat(next()).isInstanceOf(TaskEvent.LostClaim.class);
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
        }
    }

    /** The hook of a context says what the whole batch did, so it must not write that when a task of it is no longer ours. */
    @Test
    void aBatchThatLostATaskIsCommittedOneByOne() throws Exception {
        TopicOptions options = options(o -> o.concurrency(2).batchSize(2));
        TestDb.update(ds, "CREATE TABLE told (tasks text)");
        TestDb.seed(ds, "lost-in-batch", options, "lost", "kept");
        AtomicInteger runs = new AtomicInteger();
        ClaimContextRegistration<Told> context = ClaimContextRegistration.<Told>builder("told", (_, _) -> new Told()).bind(Told.class)
            .topicNames("lost-in-batch").build();
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = (VardeEngine) node(ds, "lost-in-batch", options, task -> {
            if (task.identifier().equals("lost") && runs.incrementAndGet() == 1) {
                TestDb.update(ds, "UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + task.id());
            }
            return Decision.success();
        }).claimContext(context).build()) {
            varde.start();
            TestDb.await(() -> outcomes.stream().filter(TaskEvent.Completed.class::isInstance).count() == 2);
            assertThat(outcomes.stream().filter(TaskEvent.LostClaim.class::isInstance)).hasSize(1);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM told WHERE tasks = 'kept'")).isEqualTo(1);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM told WHERE tasks = 'lost'")).as("when it ran again").isEqualTo(1);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM told")).isEqualTo(2);
            assertThat(log.lines("Batch commit failed on topic lost-in-batch (io.github.khopland.varde.VardeException: Claim fenced: ",
                "committing its 2 tasks one by one")).hasSize(1);
        }
    }

    private static final class Told implements ClaimContext {
        @Override
        public CommitHook onCommit(List<? extends Task<?>> succeeded) {
            String keys = succeeded.stream().map(Task::identifier).collect(Collectors.joining(", "));
            return conn -> {
                try (Statement st = conn.createStatement()) {
                    st.execute("INSERT INTO told VALUES ('" + keys + "')");
                }
            };
        }
    }

    @Test
    void whatANodeGivesBackAsItStopsOthersTakeAtOnce() throws Exception {
        TopicOptions options = options(o -> o.pollInterval(HOUR).listeningPollInterval(HOUR).batchSize(2));
        AtomicReference<Varde> stopping = new AtomicReference<>();
        AtomicReference<Thread> closer = new AtomicReference<>();
        BlockingQueue<String> ran = new LinkedBlockingQueue<>();
        probe.after = sql -> {
            Thread close = new Thread(() -> stopping.get().close());
            if (HotPathTest.isClaim(sql) && closer.compareAndSet(null, close)) {
                close.start();
                TestDb.await(() -> ((VardeEngine) stopping.get()).lifecycle.draining);
            }
        };
        try (VardeEngine other = (VardeEngine) node(ds, "given-back", options, task -> {
            ran.add("other " + task.identifier());
            return Decision.success();
        }).listenNotifications(true).build()) {
            other.start();
            TestDb.await(() -> other.isListening() && !other.workers.get(other.topicIds.get("given-back")).isBusy());
            TestDb.seed(ds, "given-back", options, "a");
            VardeEngine first = (VardeEngine) node(probe.wrap(ds), "given-back", options, task -> {
                ran.add("first " + task.identifier());
                return Decision.success();
            }).listenNotifications(true).build();
            stopping.set(first);
            first.start();
            assertThat(ran.poll(20, TimeUnit.SECONDS)).isEqualTo("other a");
            closer.get().join(Duration.ofSeconds(20));
        }
    }
}
