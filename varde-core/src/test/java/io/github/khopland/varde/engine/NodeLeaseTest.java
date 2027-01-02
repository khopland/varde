package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** What a heartbeat does. No other one comes in between here, and workers look for tasks by themselves only once an hour. */
class NodeLeaseTest {

    private static final Duration LEASE = Duration.ofMinutes(5);

    private HikariDataSource ds;
    private final BlockingQueue<String> ran = new LinkedBlockingQueue<>();
    private final List<Duration> heartbeats = new CopyOnWriteArrayList<>();
    private volatile TaskHandler<String> handler = _ -> Decision.success();

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(10);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private VardeEngine node(boolean processes) {
        return node(processes, null);
    }

    private VardeEngine node(boolean processes, @Nullable TopicExtension extension) {
        return node(ds, processes, extension);
    }

    private VardeEngine node(DataSource ds, boolean processes, @Nullable TopicExtension extension) {
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        VardeEngine varde = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false)
            .configure(b -> {
                if (!processes) {
                    b.producerOnly();
                }
                if (extension != null) {
                    b.extension(extension);
                }
            })
            .heartbeatInterval(Duration.ofMinutes(1)).nodeLease(LEASE)
            .shutdownDrainTimeout(Duration.ofMillis(10))
            .observer(new VardeObserver() {
                @Override
                public void onHeartbeat(boolean alive, Duration duration) {
                    heartbeats.add(duration);
                }
            })
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> {
                TaskHandler<String> now = handler; // whoever hears that it runs may set the next one
                ran.add(task.identifier());
                return now.handle(task);
            })).internalTopic(InternalTopic.producerOnly("done", TestDb.STRING, null)).build();
        varde.start();
        return varde;
    }

    private static TopicWorker<?> worker(VardeEngine varde) {
        return varde.workers.values().iterator().next();
    }

    private void pushWithSql(String key) throws SQLException {
        TestDb.update(ds, "INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, content_type, payload)"
            + " SELECT nextval('varde.task_id_seq'), id, now(), now(), '" + key + "', 'json', '\"v\"' FROM varde.topic WHERE name = 'mail'");
    }

    /** As if no heartbeat had succeeded for a while. */
    private static void silent(VardeEngine varde, Duration since) {
        varde.lease.renewed(System.nanoTime() - since.toNanos());
    }

    private void assertRuns(String key) throws InterruptedException {
        assertThat(ran.poll(10, TimeUnit.SECONDS)).isEqualTo(key);
    }

    @Test
    void aNodeThatHeardNothingForAlmostItsWholeLeaseWaitsForAnAnswer() throws Exception {
        try (VardeEngine varde = node(true); CapturedLog log = new CapturedLog()) {
            long id = varde.nodeId();
            silent(varde, LEASE.minusMinutes(2));
            assertThat(varde.lease.isFenced()).isFalse();
            assertThat(varde.mayCommit()).isTrue();

            TestDb.await(() -> !worker(varde).isBusy());
            silent(varde, LEASE);
            assertThat(varde.lease.isFenced()).isTrue();
            assertThat(varde.mayCommit()).isFalse();
            assertThat(log.lines("Varde node " + id + " is FENCED", "no heartbeat succeeded for almost its whole lease")).hasSize(1);

            pushWithSql("meanwhile");
            varde.wakeAll();
            TestDb.await(() -> !worker(varde).isBusy());
            assertThat(ran).as("it may not claim").isEmpty();
            varde.lease.heartbeat();
            assertRuns("meanwhile");
            assertThat(varde.nodeId()).isEqualTo(id);
            assertThat(heartbeats).singleElement().satisfies(d -> assertThat(d).isBetween(Duration.ZERO, Duration.ofMinutes(1)));
        }
    }

    @Test
    void aNodeWhoseLeaseIsGoneRunsWhatItFindsUnderItsNewId() throws Exception {
        CountDownLatch interrupted = new CountDownLatch(1);
        try (VardeEngine varde = node(true); CapturedLog log = new CapturedLog()) {
            long id = varde.nodeId();
            handler = _ -> {
                try {
                    new CountDownLatch(1).await();
                } finally {
                    interrupted.countDown();
                }
                return Decision.success();
            };
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "lost", "v"));
            assertRuns("lost");
            handler = _ -> Decision.success();
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second'");
            varde.lease.heartbeat();
            assertThat(varde.nodeId()).isPositive().isNotEqualTo(id);
            assertThat(interrupted.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(log.lines("Varde node " + id + " is FENCED", "its lease expired or another node stopped it")).hasSize(1);
            assertThat(log.lines("goes on as node " + varde.nodeId() + "; the 1 task(s) that it was running run again")).hasSize(1);
            assertRuns("lost");

            TestDb.await(() -> !worker(varde).isBusy());
            silent(varde, LEASE);
            assertThat(varde.lease.isFenced()).isTrue(); // so that the worker waits for the lease, and for nothing else
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second'");
            pushWithSql("meanwhile");
            varde.lease.heartbeat();
            assertRuns("meanwhile");
        }
    }

    @Test
    void aHeartbeatLearnsHowTheTopicIsOrdered() throws Exception {
        try (VardeEngine varde = node(true)) {
            assertThat(worker(varde).ordering).isEqualTo(Codes.of(Ordering.FIFO));
            assertThat(worker(varde).laneBlocking).isFalse();
            TestDb.update(ds, "UPDATE varde.topic SET settings = settings || '{\"ordering\": \"SINGULAR\", \"lane_blocking\": \"ON_DEAD_LETTER\"}' WHERE name = 'mail'");
            varde.lease.heartbeat();
            assertThat(worker(varde).ordering).isEqualTo(Codes.of(Ordering.SINGULAR));
            assertThat(worker(varde).laneBlocking).isTrue();
        }
    }

    /** The database says that this node runs the task, but it does not know of it. */
    @Test
    void aTaskThatTheNodeLostTrackOfRunsAgain() throws Exception {
        try (VardeEngine varde = node(true)) {
            TestDb.await(() -> !worker(varde).isBusy());
            pushWithSql("lost");
            TestDb.update(ds, "UPDATE varde.run_queue SET stage = 1, claims = 1, node_id = " + varde.nodeId());
            varde.lease.suspectLost = true;
            varde.lease.heartbeat();
            assertThat(ran).isEmpty();
            varde.lease.heartbeat();
            assertRuns("lost");
        }
    }

    /** Someone's open transaction, such as one that sent a signal, must not cost the node its lease. */
    @Test
    void aHeartbeatDoesNotWaitForALostClaimThatIsLocked() throws Exception {
        try (VardeEngine varde = node(true)) {
            TestDb.await(() -> !worker(varde).isBusy());
            pushWithSql("lost");
            TestDb.update(ds, "UPDATE varde.run_queue SET stage = 1, claims = 1, node_id = " + varde.nodeId());
            try (Connection other = ds.getConnection()) {
                other.setAutoCommit(false);
                try (Statement st = other.createStatement()) {
                    st.executeUpdate("UPDATE varde.run_queue SET priority = priority");
                }
                varde.lease.suspectLost = true;
                assertTimeoutPreemptively(Duration.ofSeconds(10), () -> heartbeats(varde, 4));
                assertThat(varde.isHealthy()).isTrue();
                assertThat(ran).isEmpty();
                other.rollback();
            }
            assertRuns("lost");
        }
    }

    /** As after a failover that lost the commit in which the node had stored them. */
    @ParameterizedTest
    @ValueSource(strings = { "NULL", "0" })
    void aHeartbeatStoresSettingsAgainThatWereLost(String version) throws Exception {
        TopicRef<String> target = TopicRef.of("mail-failed", String.class);
        TopicOptions options = TopicOptions.builder().ordering(Ordering.SINGULAR).onDeadLetter(target).settingsVersion(1).build();
        try (VardeEngine varde = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false)
                .heartbeatInterval(Duration.ofMinutes(1)).nodeLease(LEASE)
                .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> {
                    ran.add(task.identifier());
                    return Decision.deadLetter(new IllegalStateException("simulated"));
                })).topic(target, task -> {
                    ran.add("follow-up of " + task.identifier());
                    return Decision.success();
                }).build()) {
            varde.start();
            long id = TestDb.query(ds, "SELECT id FROM varde.topic WHERE name = 'mail'");
            TestDb.update(ds, "UPDATE varde.topic SET settings = '{}', settings_version = " + version + " WHERE name = 'mail'");
            TestDb.update(ds, "INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, stage, identifier) SELECT"
                + " nextval('varde.task_id_seq'), id, now(), now() + interval '1 hour', 2, 'later' FROM varde.topic WHERE name = 'mail'");
            try (Connection other = ds.getConnection()) { // whoever has locked a task does not hold up the heartbeat
                other.setAutoCommit(false);
                try (Statement st = other.createStatement()) {
                    st.executeUpdate("UPDATE varde.run_queue SET priority = priority");
                }
                heartbeats(varde, 1);
                other.rollback();
            }
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
            assertThat(TestDb.query(ds, "SELECT id FROM varde.topic WHERE name = 'mail' AND settings_version = 1")).isEqualTo(id);
            varde.housekeeper.sweep();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE lane_key = 'later'")).isEqualTo(1);
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "k", "v"));
            assertRuns("k");
            assertRuns("follow-up of k");
        }
    }

    /** During a rolling deploy, a node of the old release leaves the settings of the new one alone. */
    @Test
    void aHeartbeatLeavesNewerSettingsAlone() throws Exception {
        try (VardeEngine varde = node(true)) {
            TestDb.update(ds, "UPDATE varde.topic SET settings_version = 7, settings = settings || '{\"retry_max_attempts\": \"9\"}'"
                + " WHERE name = 'mail'");
            heartbeats(varde, 2);
            assertThat(TestDb.query(ds, "SELECT (settings ->> 'retry_max_attempts')::int * 10 + settings_version FROM varde.topic"
                + " WHERE name = 'mail'")).isEqualTo(97);
        }
    }

    /** As after a failover that lost a topic, which someone has pushed to again in a transaction that is still open. */
    @Test
    void aHeartbeatDoesNotWaitForATopicThatIsNotCommitted() throws Exception {
        try (VardeEngine varde = node(true)) {
            TestDb.update(ds, "DELETE FROM varde.topic WHERE name = 'mail'");
            try (Connection other = ds.getConnection()) {
                other.setAutoCommit(false);
                varde.topicStore.idOf(other, "mail", null);
                assertTimeoutPreemptively(Duration.ofSeconds(10), () -> heartbeats(varde, 1));
                assertThat(varde.lease.isFenced()).isFalse();
                other.commit();
            }
            heartbeats(varde, 1);
            assertThat(varde.isHealthy()).isTrue();
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "found", "v"));
            assertRuns("found");
        }
    }

    /** A due task that is still there is locked. To look again at once, over and over, would only keep the database busy. */
    @Test
    void theLeaderLooksOnceASecondAtWhatIsLocked() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        AtomicInteger looks = new AtomicInteger();
        try (VardeEngine varde = node(probe.wrap(ds), true, null); Connection other = ds.getConnection()) {
            assertThat(varde.lease.isLeader()).isTrue();
            TestDb.await(() -> !worker(varde).isBusy());
            pushWithSql("due");
            other.setAutoCommit(false);
            try (Statement st = other.createStatement()) {
                TestDb.update(ds, "UPDATE varde.run_queue SET stage = 2, run_at = now() - interval '1 minute'");
                st.executeUpdate("UPDATE varde.run_queue SET priority = priority");
            }
            probe.before = sql -> looks.addAndGet(sql.contains("AS wake_at") ? 1 : 0);
            varde.housekeeper.dueIn(Duration.ZERO);
            TestDb.await(() -> looks.get() > 0);
            long start = System.nanoTime();
            TestDb.await(() -> looks.get() >= 4);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(1_500));
            other.rollback();
            assertRuns("due");
        }
    }

    /** A look may read the whole queue, but nothing tells how long Postgres is still at work on a claim that got lost. */
    @Test
    void aNodeLooksForLostClaimsLessAndLessOften() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        AtomicInteger looks = new AtomicInteger();
        probe.before = sql -> looks.addAndGet(sql.contains("<> ALL") ? 1 : 0);
        try (VardeEngine varde = node(probe.wrap(ds), true, null)) {
            heartbeats(varde, 5);
            assertThat(looks).as("without a reason").hasValue(0);
            varde.lease.suspectLost = true;
            heartbeats(varde, 2);
            assertThat(looks).as("at once, and at the next heartbeat").hasValue(2);
            heartbeats(varde, 14);
            assertThat(looks).as("after 3, 7 and 15 heartbeats").hasValue(5);
            varde.lease.suspectLost = true;
            heartbeats(varde, 2);
            assertThat(looks).as("soon again after the next one").hasValue(7);
        }
    }

    private static void heartbeats(VardeEngine varde, int count) {
        for (int i = 0; i < count; i++) {
            varde.lease.heartbeat();
        }
    }

    /** Workers may claim as soon as the node has its new id, which is before the heartbeat that got it is done. */
    @Test
    void aClaimThatGetsLostWhileTheNodeGetsANewIdIsPutBack() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        probe.after = sql -> {
            VardeEngine varde = ref.get();
            if (varde != null && sql.contains("INSERT INTO varde.node")) {
                pushWithSql("lost");
                TestDb.update(ds, "UPDATE varde.run_queue SET stage = 1, claims = 1, node_id ="
                    + " (SELECT id FROM varde.node WHERE stopped_at IS NULL AND expires_at > now())");
                varde.lease.suspectLost = true;
            }
        };
        try (VardeEngine varde = node(probe.wrap(ds), true, null)) {
            TestDb.await(() -> !worker(varde).isBusy());
            long id = varde.nodeId();
            ref.set(varde);
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second'");
            varde.lease.heartbeat();
            assertThat(varde.nodeId()).isNotEqualTo(id);
            heartbeats(varde, 2);
            assertRuns("lost");
        }
    }

    @Test
    void aNodeWithoutWorkersHasNoLease() throws Exception {
        try (VardeEngine varde = node(false)) {
            silent(varde, LEASE);
            assertThat(varde.lease.isFenced()).isFalse();
            varde.lease.heartbeat();
            assertThat(heartbeats).isEmpty();
            assertThat(varde.nodeId()).isZero();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node")).isZero();
        }
    }

    /** What still runs when a node gives up on it is put back by the node itself, and its batch may be complete by that. */
    @Test
    void aNodeThatStopsFinishesWhatIsCancelled() throws Exception {
        CountDownLatch finish = new CountDownLatch(1);
        VardeEngine varde = node(true);
        try {
            handler = _ -> {
                while (true) {
                    try {
                        finish.await();
                        return Decision.success();
                    } catch (InterruptedException _) {
                        // goes on, as a handler should not
                    }
                }
            };
            long batch = varde.batches().pushAll("b", List.of(TaskDraft.ofInternal("mail", TestDb.STRING, "k", "v")),
                TaskDraft.ofInternal("done", TestDb.STRING, "done", "v")).batchId();
            assertRuns("k");
            assertThat(varde.admin().searchByIdentifier("k", 1)).singleElement()
                .satisfies(task -> assertThat(varde.admin().tasks(task.taskId()).cancel()).isEqualTo(1));
            varde.close();
            assertThat(varde.batches().get(batch).orElseThrow().state()).isEqualTo(BatchInfo.State.COMPLETED);
            assertThat(varde.lease.lock.isLocked()).as("or it could not start again").isFalse();
        } finally {
            finish.countDown();
            varde.close();
        }
    }

    /** A heartbeat that is under way might register the node again after it had stopped. */
    @Test
    void aNodeDoesNotStopDuringAHeartbeat() throws Exception {
        VardeEngine varde = node(true);
        Thread closing;
        varde.lease.lock.lock();
        try {
            closing = Thread.ofVirtual().start(varde::close);
            TestDb.await(varde.lease.lock::hasQueuedThreads);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node WHERE stopped_at IS NULL")).isEqualTo(1);
        } finally {
            varde.lease.lock.unlock();
        }
        assertThat(closing.join(Duration.ofSeconds(20))).isTrue();
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node WHERE stopped_at IS NULL")).isZero();
    }

    @Test
    void theLowestLiveWorkerNodeIsLeaderAndHandsOffWhenItStops() throws Exception {
        try (VardeEngine first = node(true); VardeEngine second = node(true); VardeEngine producer = node(false)) {
            first.lease.heartbeat();
            second.lease.heartbeat();
            VardeEngine lower = first.nodeId() < second.nodeId() ? first : second;
            VardeEngine higher = lower == first ? second : first;

            assertThat(lower.lease.isLeader()).isTrue();
            assertThat(higher.lease.isLeader()).isFalse();
            assertThat(producer.lease.isLeader()).isFalse();

            lower.close();
            assertThat(lower.lease.isLeader()).isFalse();
            higher.lease.heartbeat();
            assertThat(higher.lease.isLeader()).isTrue();
        }
    }

    @Test
    void anIdleHeartbeatSkipsTheCancelRequestsStatement() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        List<String> sqls = new CopyOnWriteArrayList<>();
        probe.before = sqls::add;
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("idle-hb").migrateSchema(false)
                .listenNotifications(false).heartbeatInterval(Duration.ofMinutes(1)).nodeLease(LEASE)
                .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, _ -> {
                    entered.countDown();
                    release.await();
                    return Decision.success();
                })).build()) {
            varde.start();
            TestDb.await(() -> !worker(varde).isBusy());
            sqls.clear();

            varde.lease.heartbeat();
            assertThat(sqls).filteredOn(s -> s.contains("UPDATE varde.node"))
                .isNotEmpty()
                .allSatisfy(s -> assertThat(s).doesNotContain("cancel_requested_at"));

            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "running", "v"));
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            sqls.clear();

            varde.lease.heartbeat();
            assertThat(sqls).filteredOn(s -> s.contains("UPDATE varde.node"))
                .isNotEmpty()
                .anySatisfy(s -> assertThat(s).contains("cancel_requested_at"));
            release.countDown();
        } finally {
            release.countDown();
        }
    }

    /** If a worker thread fences the node while a successful heartbeat DB round trip is in flight, renewal still unfences it. */
    @Test
    void heartbeatRenewalUnfencesWhenFencedConcurrentlyDuringRoundTrip() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        java.util.concurrent.atomic.AtomicReference<VardeEngine> ref = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicBoolean triggerMidHeartbeat = new java.util.concurrent.atomic.AtomicBoolean();
        probe.before = sql -> {
            if (sql.contains("UPDATE varde.node") && triggerMidHeartbeat.getAndSet(false)) {
                VardeEngine eng = ref.get();
                silent(eng, LEASE);
                assertThat(eng.lease.isFenced()).isTrue();
            }
        };
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("race-fence").migrateSchema(false)
                .listenNotifications(false).heartbeatInterval(Duration.ofMinutes(1)).nodeLease(LEASE)
                .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, _ -> Decision.success())).build()) {
            ref.set(varde);
            varde.start();
            triggerMidHeartbeat.set(true);

            varde.lease.heartbeat();

            assertThat(triggerMidHeartbeat).as("mid-heartbeat fence was injected").isFalse();
            assertThat(varde.lease.fenced).isFalse();
            assertThat(varde.lease.healthy).isTrue();
            assertThat(varde.isHealthy()).isTrue();
        }
    }

    /** A duplicate random node id on registration (SQLSTATE 23505) retries transparently instead of failing startup. */
    @Test
    void nodeRegistrationRetriesOnRandomIdCollision() throws Exception {
        JdbcProbe probe = new JdbcProbe();
        AtomicInteger collisionsLeft = new AtomicInteger(7); // the eighth attempt is the last
        probe.before = sql -> {
            if (sql.contains("INSERT INTO varde.node") && collisionsLeft.getAndDecrement() > 0) {
                throw new SQLException("duplicate key value violates unique constraint \"node_pkey\"", "23505");
            }
        };
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("collide").migrateSchema(false)
                .listenNotifications(false).heartbeatInterval(Duration.ofMinutes(1)).nodeLease(LEASE)
                .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, _ -> Decision.success())).build()) {
            varde.start();
            assertThat(varde.nodeId()).isPositive();
            assertThat(collisionsLeft.get()).isLessThanOrEqualTo(0);
        }
    }

    @Test
    void anExtensionHearsOfEachConcurrencyOverrideOnce() throws Exception {
        List<String> heard = new ArrayList<>();
        AtomicReference<ExtensionContext> context = new AtomicReference<>();
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "listens";
            }

            @Override
            public void onStart(ExtensionContext started) {
                context.set(started);
                started.onConcurrencyOverrideChanged((_, _) -> {
                    throw new NoClassDefFoundError("simulated");
                });
                started.onConcurrencyOverrideChanged((topic, override) -> heard.add(topic + (override == null ? " none"
                    : " " + override.perNode() + " " + override.updatedAt() + " " + override.updatedBy())));
            }
        };
        try (VardeEngine varde = node(true, extension); CapturedLog log = new CapturedLog()) {
            assertThat(heard).isEmpty();
            assertThat(context.get().concurrencyOverride("mail")).isEmpty();
            TestDb.update(ds, "UPDATE varde.topic SET concurrency = '{\"per_node\": 5, \"updated_at\": \"2026-01-01T00:00:00Z\","
                + " \"updated_by\": \"kari\"}' WHERE name = 'mail'");
            varde.lease.heartbeat();
            varde.lease.heartbeat();
            String five = "mail 5 2026-01-01T00:00:00Z kari";
            assertThat(heard).containsExactly(five);
            assertThat(varde.lease.healthy).isTrue();
            assertThat(log.lines("Concurrency override listener failed for topic mail: java.lang.NoClassDefFoundError: simulated")).hasSize(1);
            assertThat(context.get().concurrencyOverride("mail").orElseThrow().perNode()).isEqualTo(5);
            assertThat(context.get().concurrencyOverride("done")).as("no task of it runs here").isEmpty();
            assertThat(context.get().concurrencyOverride("unknown")).isEmpty();

            varde.close();
            varde.start();
            assertThat(heard).as("the listeners of the first run are gone").containsExactly(five, five);
            TestDb.update(ds, "UPDATE varde.topic SET concurrency = NULL WHERE name = 'mail'");
            varde.lease.heartbeat();
            assertThat(heard).containsExactly(five, five, "mail none");
        }
    }

    /** The clock may count from anywhere, also from below zero. */
    @Test
    void aNodeIsFencedOnceItWasSilentForTooLong() {
        AtomicLong nanos = new AtomicLong(-Duration.ofDays(1).toNanos());
        NanoClock clock = new NanoClock() {
            @Override
            public long nanoTime() {
                return nanos.get();
            }

            @Override
            public Instant now() {
                return Instant.now();
            }
        };
        NodeLease lease = new NodeLease((VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false)
            .heartbeatInterval(Duration.ofMinutes(1)).nodeLease(LEASE).build(), clock);
        lease.id = 1;
        lease.renewed(nanos.get());
        nanos.addAndGet(NodeLease.maxSilentNanos(Duration.ofMinutes(1), LEASE));
        assertThat(lease.isFenced()).isFalse();
        nanos.addAndGet(1);
        assertThat(lease.isFenced()).isTrue();
    }

    /** The node no longer counts it as its own, but its slot still has it. */
    @Test
    void aForcedShutdownAlsoInterruptsAHandlerThatOutlivedTheLease() throws Exception {
        AtomicInteger interrupts = new AtomicInteger();
        VardeEngine varde = node(true);
        try {
            handler = _ -> {
                while (interrupts.get() < 2) {
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException _) {
                        interrupts.incrementAndGet();
                    }
                }
                return Decision.success();
            };
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "k", "v"));
            assertRuns("k");
            handler = _ -> Decision.success();
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second'");
            varde.lease.heartbeat();
            TestDb.await(() -> interrupts.get() == 1);
        } finally {
            varde.close();
        }
        TestDb.await(() -> interrupts.get() == 2);
    }
}
