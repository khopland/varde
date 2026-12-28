package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What a worker makes of the ways a handler can end, and whom it interrupts when. */
class TopicWorkerTest {

    private static final Duration HOUR = Duration.ofHours(1);

    private static HikariDataSource ds;

    /** What the observer heard of the scopes and the outcomes. */
    private final BlockingQueue<String> scopes = new LinkedBlockingQueue<>();
    private final BlockingQueue<TaskEvent.Outcome> outcomes = new LinkedBlockingQueue<>();

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(20);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private final class Scope implements VardeObserver.Scope {
        @Override
        public void onError(Throwable error) {
            scopes.add("error " + error.getMessage());
        }

        @Override
        public void close() {
            scopes.add("closed");
        }
    }

    private final VardeObserver observer = new VardeObserver() {
        @Override
        public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
            return new TopicWorkerTest.Scope();
        }

        @Override
        public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
            return new TopicWorkerTest.Scope();
        }

        @Override
        public void onEvent(TaskEvent event) {
            if (event instanceof TaskEvent.Outcome outcome) {
                outcomes.add(outcome);
            }
        }
    };

    private static TopicOptions options(UnaryOperator<TopicOptions.Builder> more) {
        return more.apply(TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().withBackoff(HOUR, HOUR).deadLetterAt(IllegalArgumentException.class))).build();
    }

    private Varde.Builder node(InternalTopic<String> topic) {
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false).observer(observer)
            .heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(30)).internalTopic(topic);
    }

    private static VardeEngine start(Varde.Builder node) {
        VardeEngine varde = (VardeEngine) node.build();
        varde.start();
        return varde;
    }

    private static long push(Varde varde, String topic, String key) {
        return varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, key, "v")).taskId();
    }

    private TaskEvent.Outcome next() throws InterruptedException {
        TaskEvent.Outcome outcome = outcomes.poll(20, TimeUnit.SECONDS);
        assertThat(outcome).as("an outcome").isNotNull();
        assertThat(outcome.handlerDuration()).as("the handler's time").isBetween(Duration.ZERO, Duration.ofMinutes(1));
        assertThat(outcome.commitDuration()).as("the commit's time").isBetween(Duration.ZERO, Duration.ofMinutes(1));
        return outcome;
    }

    private static @Nullable Throwable error(TaskEvent.Outcome outcome) {
        return outcome instanceof TaskEvent.Retried r ? r.error() : outcome instanceof TaskEvent.DeadLettered d ? d.error() : null;
    }

    private static void awaitInterrupt() throws InterruptedException {
        assertThat(new CountDownLatch(1).await(20, TimeUnit.SECONDS)).as("nobody interrupts this").isTrue();
    }

    /** A decision that names its cause counts like the exception itself, unless it also says when to run again. */
    @Test
    void theRetryPolicyDecidesWhatAReturnedFailureIs() throws Exception {
        AtomicReference<Decision> decision = new AtomicReference<>(Decision.success());
        try (VardeEngine varde = start(node(InternalTopic.of("returned", TestDb.STRING, options(o -> o), _ -> decision.get())))) {
            push(varde, "returned", "k");
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(scopes).containsExactly("closed");
            scopes.clear();

            decision.set(Decision.retry(new IllegalArgumentException("never works")));
            push(varde, "returned", "k");
            assertThat(next()).isInstanceOf(TaskEvent.DeadLettered.class);
            assertThat(scopes).containsExactly("error never works", "closed");
            scopes.clear();

            decision.set(Decision.deadLetter(new IllegalStateException("given up")));
            push(varde, "returned", "k");
            assertThat(next()).isInstanceOf(TaskEvent.DeadLettered.class);
            assertThat(scopes).containsExactly("error given up", "closed");

            decision.set(Decision.retryUncounted(HOUR, new IllegalArgumentException("not its fault")));
            push(varde, "returned", "k");
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Retried.class, r -> assertThat(r.counted()).isFalse());
            decision.set(Decision.retryUncounted(new IllegalArgumentException("not its fault")));
            push(varde, "returned", "k");
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Retried.class, r -> assertThat(r.counted()).isFalse());

            decision.set(Decision.retryAfter(HOUR, new IllegalArgumentException("knows when")));
            push(varde, "returned", "k");
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Retried.class, r -> assertThat(r.counted()).isTrue());
        }
    }

    @ParameterizedTest
    @CsvSource({ "false, 1", "true, 1", "true, 2" })
    void anObserverHearsWhatAHandlerThrows(boolean batch, int tasks) throws Exception {
        String topic = "thrown-" + batch + "-" + tasks;
        AtomicBoolean fails = new AtomicBoolean(true);
        TopicOptions options = options(o -> o.batchSize(tasks));
        InternalTopic<String> registration = batch
            ? InternalTopic.batch(topic, TestDb.STRING, options, _ -> {
                if (fails.get()) {
                    throw new IllegalArgumentException("thrown");
                }
                return Map.of();
            })
            : InternalTopic.of(topic, TestDb.STRING, options, _ -> {
                throw new IllegalArgumentException("thrown");
            });
        TestDb.seed(ds, topic, options, tasks == 1 ? new String[] { "a" } : new String[] { "a", "b" });
        try (VardeEngine varde = start(node(registration))) {
            for (int i = 0; i < tasks; i++) {
                assertThat(next()).isInstanceOfSatisfying(TaskEvent.DeadLettered.class, d -> assertThat(d.error()).hasMessage("thrown"));
            }
            assertThat(scopes).containsExactly("error thrown", "closed");
            if (batch) {
                scopes.clear();
                fails.set(false);
                push(varde, topic, "c");
                assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
                assertThat(scopes).containsExactly("closed");
            }
        }
    }

    /** The handler may pass the interrupt on as it likes, also as another exception with the flag set again. */
    @Test
    void aFailureAfterAnInterruptCountsAsWhatInterruptedIt() throws Exception {
        AtomicReference<Thread> running = new AtomicReference<>();
        AtomicBoolean flag = new AtomicBoolean(true);
        try (VardeEngine varde = start(node(InternalTopic.of("interrupted", TestDb.STRING,
                options(o -> o.batchDeadline(Duration.ofMillis(300))), _ -> {
                    running.set(Thread.currentThread());
                    try {
                        awaitInterrupt();
                    } catch (InterruptedException e) {
                        if (flag.get()) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    throw new IllegalStateException("closed by an interrupt");
                })))) {
            push(varde, "interrupted", "late");
            assertThat(error(next())).hasMessageContaining("deadline").hasRootCauseMessage("closed by an interrupt");
            flag.set(false);
            push(varde, "interrupted", "late");
            assertThat(error(next())).as("the handler dealt with the interrupt, and failed by itself").hasMessage("closed by an interrupt");
        }
    }

    @Test
    void aCancelledHandlerThatFailsIsNotAFailure() throws Exception {
        CountDownLatch running = new CountDownLatch(2);
        try (VardeEngine varde = start(node(InternalTopic.of("cancelled", TestDb.STRING, options(o -> o.concurrency(2)), task -> {
            running.countDown();
            try {
                awaitInterrupt();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalArgumentException("closed by an interrupt");
        })))) {
            long id = push(varde, "cancelled", "k");
            long other = push(varde, "cancelled", "other");
            assertThat(running.await(20, TimeUnit.SECONDS)).isTrue();
            varde.activeTasks.get(id).requestCancel();
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Cancelled.class, c -> assertThat(c.run().taskId()).isEqualTo(id));
            varde.activeTasks.get(other).interrupt();
            assertThat(next()).isInstanceOf(TaskEvent.DeadLettered.class);
        }
    }

    @Test
    void onlyABatchOfOneIsInterruptedByACancelRequest() throws Exception {
        TopicOptions options = options(o -> o.batchSize(2));
        CountDownLatch both = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        TestDb.seed(ds, "cancelled-batch", options, "a", "b");
        try (VardeEngine varde = start(node(InternalTopic.batch("cancelled-batch", TestDb.STRING, options, tasks -> {
            if (tasks.size() == 1) {
                both.countDown();
                awaitInterrupt();
            }
            both.countDown();
            assertThat(go.await(20, TimeUnit.SECONDS)).isTrue();
            return Map.of();
        })))) {
            assertThat(both.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(varde.activeTasks).hasSize(2);
            varde.activeTasks.values().iterator().next().requestCancel();
            go.countDown();
            assertThat(next()).as("the others of the batch go on").isInstanceOf(TaskEvent.Completed.class);
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);

            long id = push(varde, "cancelled-batch", "alone");
            TestDb.await(() -> varde.activeTasks.containsKey(id));
            varde.activeTasks.get(id).requestCancel();
            assertThat(next()).isInstanceOf(TaskEvent.Cancelled.class);
        }
    }

    @Test
    void aBatchOfOneThatReportsTheInterruptOfACancelRequest() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        try (VardeEngine varde = start(node(InternalTopic.batch("cancelled-one", TestDb.STRING, options(o -> o), tasks -> {
            running.countDown();
            try {
                awaitInterrupt();
            } catch (InterruptedException e) {
                return Map.of(tasks.getFirst().id(), Decision.retry(e));
            }
            return Map.of();
        })))) {
            long id = push(varde, "cancelled-one", "k");
            assertThat(running.await(20, TimeUnit.SECONDS)).isTrue();
            varde.activeTasks.get(id).requestCancel();
            assertThat(next()).isInstanceOf(TaskEvent.Cancelled.class);
        }
    }

    /** A batch handler reports an interrupt for each task, and only the deadline makes it one of those. */
    @Test
    void aBatchThatReportsTheInterruptOfItsDeadline() throws Exception {
        TopicOptions options = options(o -> o.batchSize(2).batchDeadline(Duration.ofMillis(300)));
        TestDb.seed(ds, "late-batch", options, "interrupted", "own");
        try (VardeEngine _ = start(node(InternalTopic.batch("late-batch", TestDb.STRING, options, tasks -> {
            InterruptedException interrupt = new InterruptedException("told to stop");
            try {
                awaitInterrupt();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return Map.of(tasks.getFirst().id(), Decision.retry(interrupt),
                tasks.getLast().id(), Decision.retry(new IllegalStateException("its own failure")));
        })))) {
            assertThat(error(next())).hasMessageContaining("deadline").hasRootCauseMessage("told to stop");
            assertThat(error(next())).hasMessage("its own failure");
        }
    }

    /** A deadline or a cancel request that comes after the handler has returned must not hit the commit. */
    @ParameterizedTest
    @ValueSource(strings = { "handler", "single", "batch", "context" })
    void nothingInterruptsTheCommit(String kind) throws Exception {
        String topic = "commit-" + kind;
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        List<Boolean> interrupted = new CopyOnWriteArrayList<>();
        CommitHook hook = _ -> {
            interrupted.add(Thread.currentThread().isInterrupted());
            ref.get().activeTasks.values().forEach(task -> {
                task.interruptForDeadline();
                task.requestCancel();
            });
            interrupted.add(Thread.currentThread().isInterrupted());
        };
        Varde.Builder node = node(kind.equals("batch")
            ? InternalTopic.batch(topic, TestDb.STRING, options(o -> o), tasks -> {
                tasks.getFirst().onCommit(hook);
                Thread.currentThread().interrupt(); // as a cancel request that came a little late leaves it
                return Map.of();
            })
            // With batches of one, the handler runs on the thread that commits
            : InternalTopic.of(topic, TestDb.STRING, options(o -> kind.equals("single") ? o.batchSize(1) : o.batchSize(2)), task -> {
                task.onCommit(hook);
                Thread.currentThread().interrupt();
                return Decision.success();
            }));
        if (kind.equals("context")) {
            node.claimContext(context(topic, new Context()));
        }
        try (VardeEngine varde = (VardeEngine) node.build()) {
            ref.set(varde);
            varde.start();
            push(varde, topic, "k");
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(interrupted).containsExactly(false, false);
        }
    }

    private static class Context implements ClaimContext {}

    private static ClaimContextRegistration<Context> context(String topic, Context context) {
        return ClaimContextRegistration.<Context>builder("context", (_, _) -> context).bind(Context.class).topicNames(topic).build();
    }

    @Test
    void tasksWhoseContextDoesNotOpenAreNotRun() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        AtomicReference<String> how = new AtomicReference<>("throws");
        TopicOptions options = options(o -> o.batchDeadline(Duration.ofMillis(300)));
        ClaimContextRegistration<Context> registration = ClaimContextRegistration.<Context>builder("context", (_, _) -> {
            if (how.get().equals("throws")) {
                throw new IllegalArgumentException("does not open");
            }
            awaitInterrupt();
            return new Context();
        }).bind(Context.class).topicNames("unopened").build();
        try (VardeEngine varde = start(node(InternalTopic.of("unopened", TestDb.STRING, options, _ -> {
            runs.incrementAndGet();
            return Decision.success();
        })).claimContext(registration))) {
            push(varde, "unopened", "k");
            assertThat(error(next())).hasMessage("does not open");
            how.set("hangs");
            push(varde, "unopened", "k");
            assertThat(error(next())).hasMessageContaining("deadline");
            assertThat(runs).hasValue(0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aContextThatCanNotJudgeFailsItsTasks(boolean hangs) throws Exception {
        String topic = "unjudged-" + hangs;
        TopicOptions options = options(o -> o.batchSize(2).batchDeadline(Duration.ofMillis(300)));
        TestDb.seed(ds, topic, options, "a", "b");
        Context context = new Context() {
            @Override
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) throws Exception {
                if (hangs) {
                    awaitInterrupt();
                }
                throw new IllegalArgumentException("can not judge");
            }
        };
        try (VardeEngine _ = start(node(InternalTopic.of(topic, TestDb.STRING, options, _ -> Decision.success()))
                .claimContext(context(topic, context)))) {
            for (int i = 0; i < 2; i++) {
                assertThat(error(next())).hasMessageContaining(hangs ? "deadline" : "can not judge");
            }
        }
    }

    /** As after a failover that lost one of the claims, and gave its id to another task that this node has claimed since. */
    @Test
    void aTaskWhoseClaimWasReplacedIsNotCommittedWithTheOthers() throws Exception {
        TopicOptions options = options(o -> o.concurrency(2).batchSize(2));
        TestDb.seed(ds, "replaced", options, "replaced", "kept");
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        List<String> runs = new CopyOnWriteArrayList<>();
        try (VardeEngine varde = (VardeEngine) node(InternalTopic.batch("replaced", TestDb.STRING, options, tasks -> {
            tasks.forEach(task -> runs.add(task.identifier()));
            if (tasks.size() == 2) {
                ref.get().activeTasks.get(tasks.getFirst().id()).replaced = true;
            }
            return Map.of();
        })).build()) {
            ref.set(varde);
            varde.start();
            TaskEvent.Outcome one = next();
            TaskEvent.Outcome two = next();
            Map<String, TaskEvent.Outcome> first = Map.of(one.run().identifier(), one, two.run().identifier(), two);
            assertThat(first.get("kept")).isInstanceOf(TaskEvent.Completed.class);
            assertThat(first.get("replaced")).isInstanceOfSatisfying(TaskEvent.LostClaim.class,
                lost -> assertThat(lost.cause()).hasMessageContaining("before it could commit"));
            assertThat(next()).as("what the database still has here runs again").isInstanceOf(TaskEvent.Completed.class);
            assertThat(runs).containsExactly("replaced", "kept", "replaced");
        }
    }

    /** The database may still take the commit, but another node may already be about to run the task again. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void whatFinishesAfterTheLeaseWasLostIsNotCommitted(boolean rejoined) throws Exception {
        String topic = "lease-lost-" + rejoined;
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        TestDb.seed(ds, topic, options(o -> o), topic);
        String row = "FROM varde.run_queue WHERE identifier = '" + topic + "'";
        try (VardeEngine varde = (VardeEngine) node(InternalTopic.of(topic, TestDb.STRING, options(o -> o), _ -> {
            if (rejoined) {
                newLease(ref.get());
            } else {
                ref.get().lease.fenced = true;
            }
            return Decision.success();
        })).heartbeatInterval(HOUR).nodeLease(Duration.ofHours(3)).build()) {
            ref.set(varde);
            varde.start();
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.LostClaim.class,
                lost -> assertThat(lost.cause()).hasMessageContaining("before it could commit"));
            assertThat(TestDb.query(ds, "SELECT count(*) " + row + " AND node_id IS NOT NULL")).isEqualTo(1);
        }
        TestDb.update(ds, "DELETE " + row);
    }

    private static void newLease(VardeEngine varde) {
        varde.lease.lock.lock(); // no heartbeat meanwhile
        try {
            varde.lease.register(true);
        } finally {
            varde.lease.lock.unlock();
        }
    }

    /** Between the claim and the handler, the node may lose its lease, and another node may finish the task. */
    @Test
    void whatWasClaimedUnderAnOldIdIsForgotten() throws Exception {
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        AtomicBoolean once = new AtomicBoolean(true);
        JdbcProbe probe = new JdbcProbe();
        String row = "FROM varde.run_queue WHERE identifier = 'elsewhere'";
        probe.after = sql -> {
            if (HotPathTest.isClaim(sql) && TestDb.query(ds, "SELECT count(*) " + row + " AND node_id IS NOT NULL") == 1
                    && once.getAndSet(false)) {
                TestDb.update(ds, "DELETE " + row);
                newLease(ref.get());
            }
        };
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
                .observer(observer).heartbeatInterval(HOUR).nodeLease(Duration.ofHours(3))
                .internalTopic(InternalTopic.of("forgotten", TestDb.STRING, options(o -> o), _ -> Decision.success())).build()) {
            ref.set(varde);
            varde.start();
            long lost = push(varde, "forgotten", "elsewhere");
            TestDb.await(() -> !once.get());
            long later = push(varde, "forgotten", "later");
            assertThat(next().run().taskId()).isEqualTo(later);
            assertThat(varde.activeTasks).doesNotContainKey(lost);
        }
    }

    /** Between the claim and the handler, the node may lose its lease. */
    @Test
    void whatWasClaimedUnderAnOldIdIsGivenBack() throws Exception {
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        AtomicBoolean once = new AtomicBoolean(true);
        AtomicInteger running = new AtomicInteger();
        JdbcProbe probe = new JdbcProbe();
        TestDb.seed(ds, "old-id", options(o -> o), "k");
        probe.after = sql -> {
            if (HotPathTest.isClaim(sql) && once.getAndSet(false)) {
                running.set((int) TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE node_id = " + ref.get().nodeId()));
                newLease(ref.get());
            }
        };
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
                .observer(observer).heartbeatInterval(HOUR).nodeLease(Duration.ofHours(3))
                .internalTopic(InternalTopic.of("old-id", TestDb.STRING, options(o -> o), _ -> Decision.success())).build()) {
            ref.set(varde);
            varde.start();
            assertThat(next()).isInstanceOfSatisfying(TaskEvent.Completed.class,
                c -> assertThat(c.run().claimToken()).as("claimed again, under the new id").isEqualTo(2));
            assertThat(running).as("the first claim held it").hasValue(1);
            assertThat(outcomes).isEmpty();
            TestDb.await(() -> varde.activeTasks.isEmpty());
        }
    }

    /** What it still runs has to be committed, whatever it gives back. */
    @Test
    void aSlotThatGivesATaskBackFinishesTheOthers() throws Exception {
        TopicOptions options = options(o -> o.concurrency(2).batchSize(2));
        AtomicReference<VardeEngine> ref = new AtomicReference<>();
        AtomicReference<Thread> closer = new AtomicReference<>();
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        JdbcProbe probe = new JdbcProbe();
        String second = "FROM varde.run_queue WHERE identifier = 'given back'";
        probe.after = sql -> {
            if (HotPathTest.isClaim(sql) && TestDb.query(ds, "SELECT count(*) " + second + " AND node_id IS NOT NULL") == 1) {
                Thread close = new Thread(ref.get()::close);
                if (closer.compareAndSet(null, close)) {
                    close.start();
                    TestDb.await(() -> ref.get().lifecycle.draining);
                }
            }
        };
        VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
            .observer(observer).internalTopic(InternalTopic.of("gives-back", TestDb.STRING, options, _ -> {
                running.countDown();
                return go.await(20, TimeUnit.SECONDS) ? Decision.success() : Decision.suspend();
            })).build();
        ref.set(varde);
        varde.start();
        long first = push(varde, "gives-back", "runs");
        assertThat(running.await(20, TimeUnit.SECONDS)).isTrue();
        push(varde, "gives-back", "given back");
        TestDb.await(() -> closer.get() != null);
        TestDb.awaitQuery(ds, "SELECT count(*) " + second + " AND node_id IS NULL", 1);
        go.countDown();
        assertThat(next()).isInstanceOfSatisfying(TaskEvent.Completed.class, c -> assertThat(c.run().taskId()).isEqualTo(first));
        closer.get().join(Duration.ofSeconds(20));
        assertThat(outcomes).isEmpty();
        TestDb.update(ds, "DELETE " + second);
    }

    /** A gate that lets through less than there is room for is asked again at once, not when a task has finished. */
    @Test
    void aSlotFillsUpThroughAGateThatLetsOneTaskInAtATime() throws Exception {
        int tasks = 3;
        TopicOptions options = options(o -> o.concurrency(tasks).batchSize(tasks).pollInterval(HOUR));
        TestDb.seed(ds, "narrow", options, "a", "b", "c");
        CountDownLatch together = new CountDownLatch(tasks);
        TopicExtension narrow = new TopicExtension() {
            @Override
            public String name() {
                return "narrow";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions topicOptions) {
                return max -> ClaimGate.ClaimPermit.allow(Math.min(max, 1));
            }
        };
        try (VardeEngine _ = start(node(InternalTopic.of("narrow", TestDb.STRING, options, _ -> {
            together.countDown();
            return together.await(20, TimeUnit.SECONDS) ? Decision.success() : Decision.deadLetter(new IllegalStateException("alone"));
        })).extension(narrow))) {
            for (int i = 0; i < tasks; i++) {
                assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            }
        }
    }

    @Test
    void aSlotThatFailsSaysSoAndWaitsALittle() throws Exception {
        List<Long> claims = new CopyOnWriteArrayList<>();
        JdbcProbe probe = new JdbcProbe();
        probe.before = sql -> {
            if (HotPathTest.isClaim(sql)) {
                claims.add(System.nanoTime());
                if (claims.size() <= 4) {
                    throw new SQLException("the claim is to blame", "XX000");
                }
            }
        };
        TopicOptions options = options(o -> o.pollInterval(Duration.ofMillis(100)));
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = start(Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false)
                .listenNotifications(false).observer(observer)
                .internalTopic(InternalTopic.of("failing", TestDb.STRING, options, _ -> Decision.success())))) {
            push(varde, "failing", "k");
            assertThat(next()).isInstanceOf(TaskEvent.Completed.class);
            assertThat(log.lines("Worker on topic failing failed", "the claim is to blame")).hasSize(4);
            assertThat(Duration.ofNanos(claims.get(4) - claims.get(0))).isGreaterThanOrEqualTo(Duration.ofMillis(390));
        }
    }
}
