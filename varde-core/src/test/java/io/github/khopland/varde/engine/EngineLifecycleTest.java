package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class EngineLifecycleTest {

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(4);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    private static Varde.Builder node() {
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false);
    }

    private static InternalTopic<String> topic(String name) {
        return InternalTopic.of(name, TestDb.STRING, TopicOptions.builder().concurrency(2).build(), _ -> Decision.success());
    }

    private static TopicExtension extension(String name, List<String> events, boolean fails) {
        return new TopicExtension() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public void onStart(ExtensionContext context) {
                events.add("start " + name);
            }

            @Override
            public void onClose() {
                events.add("close " + name);
                if (fails) {
                    throw new IllegalStateException("can't");
                }
            }

            @Override
            public Map<String, String> diagnostics() {
                return fails ? Map.of() : Map.of("k", name);
            }
        };
    }

    @Test
    void aNodeWorksOnTheTopicsThatItsPatternsName() {
        try (VardeEngine varde = (VardeEngine) node().internalTopic(topic("mail")).internalTopic(topic("mail-old")).internalTopic(topic("sms"))
                .internalTopic(InternalTopic.producerOnly("mail-out", TestDb.STRING, null))
                .includeTopics(List.of("ma*l*")).excludeTopics(List.of("*-old"))
                .overrideTopicOptions("mail", options -> options.toBuilder().concurrency(options.concurrency() + 1).build())
                .overrideTopicOptions("mail", options -> options.toBuilder().concurrency(options.concurrency() * 5).build()).build()) {
            assertThat(varde.registeredTopicNames()).containsExactlyInAnyOrder("mail", "mail-old", "sms", "mail-out");
            varde.start();
            assertThat(varde.registeredTopicNames()).containsExactlyInAnyOrder("mail", "mail-old", "sms", "mail-out");
            assertThat(varde.lifecycle.workerTopics).containsOnlyKeys("mail");
            assertThat(varde.lifecycle.workerTopics.get("mail").concurrency()).as("the overrides apply in turn").isEqualTo(15);
        }
        try (Varde varde = node().internalTopic(topic("mail")).overrideTopicOptions("mail", _ -> null).build()) {
            assertThatThrownBy(varde::start).hasMessage("TopicOptions override returned null for mail");
        }
    }

    @Test
    void aPoolThatIsSmallerThanTheNodeNeedsIsNamed() {
        for (int slots : List.of(4, 5)) {
            try (CapturedLog log = new CapturedLog(); Varde varde = node().producerOnly().maxDbInFlight(slots).build()) {
                varde.start();
                assertThat(log.lines("maxDbInFlight (5) exceeds DataSource maximumPoolSize (4)")).hasSize(slots == 5 ? 1 : 0);
                assertThat(log.lines("exceeds")).hasSize(slots == 5 ? 1 : 0);
            }
        }
    }

    @Test
    void anExtensionThatCannotCloseDoesNotKeepOthersFromIt() {
        List<String> events = new ArrayList<>();
        try (CapturedLog log = new CapturedLog()) {
            Varde varde = node().producerOnly().extension(extension("a", events, false)).extension(extension("b", events, true)).build();
            varde.start();
            varde.start();
            assertThat(varde.health().extensionDiagnostics()).isEqualTo(Map.of("a", Map.of("k", "a")));
            varde.close();
            assertThat(events).containsExactly("start a", "start b", "close b", "close a");
            assertThat(log.lines("Extension 'b' onClose() failed")).hasSize(1);
        }
    }

    @Test
    void aNodeCanStartAgainAfterItWasClosed() throws Exception {
        List<String> events = new ArrayList<>();
        AtomicBoolean adds = new AtomicBoolean(true);
        AtomicReference<ExtensionContext> context = new AtomicReference<>();
        TopicExtension keeps = new TopicExtension() {
            @Override
            public String name() {
                return "keeps";
            }

            @Override
            public void onBeforeStart(InternalTopicRegistrar registrar) {
                if (adds.getAndSet(false)) {
                    registrar.register(topic("only once"));
                }
            }

            @Override
            public void onStart(ExtensionContext started) {
                context.set(started);
            }
        };
        VardeEngine varde = (VardeEngine) node().internalTopic(topic("again")).extension(extension("a", events, false)).extension(keeps).build();
        assertThat(varde.isLifecycleActive()).isFalse();
        for (int run = 0; run < 2; run++) {
            varde.start();
            assertThat(varde.isLifecycleActive()).isTrue();
            assertThat(varde.registeredTopicNames()).containsExactlyInAnyOrder(run == 0 ? new String[] {"again", "only once"} : new String[] {"again"});
            assertThat(varde.workers).as("none is left of the first run").hasSize(run == 0 ? 2 : 1);
            assertThat(varde.usesDirectListenConnection()).isFalse();
            assertThat(context.get().schema()).isEqualTo("varde");
            assertThat(context.get().nodeId()).isEqualTo(varde.nodeId());
            assertThat(varde.<Boolean>onWorker("again", TopicWorker::isStopping)).isFalse();
            assertThat(varde.<Boolean>onWorker("unknown", TopicWorker::isStopping)).isNull();
            varde.close();
            assertThat(varde.isLifecycleActive()).isFalse();
            assertThat(varde.isForcedStop()).isFalse();
        }
        assertThat(events).containsExactly("start a", "close a", "start a", "close a");
    }

    @Test
    void aClosedNodeLeavesNoConnectionAndNoThread() throws Exception {
        VardeEngine varde = (VardeEngine) node().internalTopic(topic("leaves")).listenNotifications(true).build();
        varde.start();
        TestDb.await(varde::isListening);
        String timers = "varde-timer-" + varde.nodeId() + "-";
        assertThat(sessionsThatListen()).isEqualTo(1);
        assertThat(threads(timers)).isPositive();
        varde.close();
        TestDb.await(() -> sessionsThatListen() == 0 && threads(timers) == 0);
    }

    private static long threads(String name) {
        return Thread.getAllStackTraces().keySet().stream().filter(thread -> thread.getName().startsWith(name)).count();
    }

    private static long sessionsThatListen() {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE 'LISTEN %'");
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    /** Its slot belongs to a worker of the last run. That one must not go on beside the new one. */
    @Test
    void aHandlerThatIgnoresItsInterruptTakesNoTasksAfterARestart() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        Varde.Builder builder = node().shutdownDrainTimeout(Duration.ofMillis(10)).internalTopic(InternalTopic.of("stubborn", TestDb.STRING,
            TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
                running.countDown();
                while (task.identifier().equals("stubborn") && go.getCount() > 0) {
                    LockSupport.parkNanos(1_000_000);
                    boolean _ = Thread.interrupted();
                }
                return Decision.success();
            }));
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = (VardeEngine) builder.build()) {
            varde.start();
            varde.push(TaskDraft.ofInternal("stubborn", TestDb.STRING, "stubborn", "v"));
            assertThat(running.await(20, TimeUnit.SECONDS)).isTrue();
            TopicWorker<?> old = varde.workers.get(varde.topicIds.get("stubborn"));
            varde.close();
            assertThat(varde.isForcedStop()).isTrue();
            assertThat(log.lines("Some handlers ignored the interrupt of a forced shutdown")).hasSize(1);
            varde.admin().topic("stubborn").pause(); // so that it does not run again, and is not known for that
            varde.start();
            assertThat(varde.activeTasks).as("the new run knows nothing of it").isEmpty();
            assertThat(varde.isForcedStop()).isFalse();
            assertThat(varde.workers.get(varde.topicIds.get("stubborn"))).isNotSameAs(old);
            go.countDown();
            TestDb.await(() -> !old.isBusy());
            assertThat(old.nextPoll()).as("when it looks for tasks next").isEmpty();
        }
    }

    /** The slot would pass its interrupt on to them, but what it does for another task may have used that up. */
    @Test
    void aForcedStopInterruptsHandlersAlsoWhileTheirSlotSavesAnotherTask() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch saving = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        AtomicBoolean saved = new AtomicBoolean();
        JdbcProbe probe = new JdbcProbe();
        probe.before = sql -> {
            if (sql.contains("width_bucket")) { // only in complete.sql
                saving.countDown();
                while (!saved.get()) {
                    LockSupport.parkNanos(1_000_000);
                    boolean _ = Thread.interrupted();
                }
            }
        };
        VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
            .shutdownDrainTimeout(Duration.ofMillis(10)).internalTopic(InternalTopic.of("one-slot", TestDb.STRING,
                TopicOptions.builder().concurrency(2).batchSize(2).build(), task -> {
                    if (task.identifier().equals("waits")) {
                        running.countDown();
                        try {
                            new CountDownLatch(1).await();
                        } catch (InterruptedException e) {
                            interrupted.countDown();
                            throw e;
                        }
                    }
                    return Decision.success();
                })).build();
        try (varde) {
            varde.start();
            varde.pushAll(List.of(TaskDraft.ofInternal("one-slot", TestDb.STRING, "waits", "v"),
                TaskDraft.ofInternal("one-slot", TestDb.STRING, "done", "v")));
            assertThat(running.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(saving.await(20, TimeUnit.SECONDS)).isTrue();
            varde.close();
            assertThat(interrupted.await(0, TimeUnit.SECONDS)).as("before the slot is done with the other").isTrue();
        } finally {
            saved.set(true);
        }
    }

    /** They get a second for what they do, and are interrupted if that takes longer. */
    @Test
    void theLoopsOfANodeEndWithIt() throws Exception {
        Set<String> stuck = ConcurrentHashMap.newKeySet();
        Set<String> interrupted = ConcurrentHashMap.newKeySet();
        JdbcProbe probe = new JdbcProbe();
        try (VardeEngine varde = (VardeEngine) Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
                .internalTopic(InternalTopic.of("loops", TestDb.STRING, TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                    _ -> Decision.success())).build()) {
            varde.start();
            probe.before = _ -> {
                String name = Thread.currentThread().getName().replaceFirst("-\\d+$", "");
                if (name.equals("varde-housekeeper") || name.equals("varde-idle-poll")) {
                    stuck.add(name);
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        interrupted.add(name);
                        throw new SQLException("interrupted", e);
                    }
                }
            };
            varde.housekeeper.dueIn(Duration.ZERO);
            TestDb.await(() -> stuck.size() == 2);
            varde.close();
            TestDb.await(() -> interrupted.equals(stuck));
        }
    }

    @Test
    void theShortestLimitDecidesHowOftenDeadlinesAreLookedAt() {
        assertThat(EngineLifecycle.deadlineSweepMs(List.of())).isEqualTo(250);
        assertThat(EngineLifecycle.deadlineSweepMs(List.of(limits(2_000, null)))).isEqualTo(100);
        assertThat(EngineLifecycle.deadlineSweepMs(List.of(limits(2_000, 1_000)))).isEqualTo(50);
        assertThat(EngineLifecycle.deadlineSweepMs(List.of(limits(2_000, 3_000)))).isEqualTo(100);
        assertThat(EngineLifecycle.deadlineSweepMs(List.of(limits(60_000, null), limits(1_000, null)))).isEqualTo(50);
        assertThat(EngineLifecycle.deadlineSweepMs(List.of(limits(60_000, null)))).as("at least this often").isEqualTo(250);
        assertThat(EngineLifecycle.deadlineSweepMs(List.of(limits(10, null)))).as("at most this often").isEqualTo(5);
    }

    private static TopicOptions limits(long batchDeadlineMs, @Nullable Integer timeoutMs) {
        TopicOptions.Builder options = TopicOptions.builder().batchDeadline(Duration.ofMillis(batchDeadlineMs));
        return (timeoutMs == null ? options : options.executionTimeout(Duration.ofMillis(timeoutMs))).build();
    }

    @Test
    void anInterruptEndsTheWaitForHandlersAndIsKept() throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        VardeEngine varde = (VardeEngine) node().shutdownDrainTimeout(Duration.ofHours(1)).internalTopic(InternalTopic.of("patient",
            TestDb.STRING, TopicOptions.builder().concurrency(1).build(), _ -> {
                running.countDown();
                new CountDownLatch(1).await();
                return Decision.success();
            })).build();
        varde.start();
        varde.push(TaskDraft.ofInternal("patient", TestDb.STRING, "k", "v"));
        assertThat(running.await(20, TimeUnit.SECONDS)).isTrue();

        AtomicBoolean kept = new AtomicBoolean();
        Runnable close = () -> {
            varde.close();
            kept.set(Thread.currentThread().isInterrupted());
        };
        Thread first = Thread.ofPlatform().start(close);
        TestDb.await(() -> varde.lifecycle.draining);
        Thread second = Thread.ofPlatform().start(close);
        second.interrupt();
        assertThat(second.join(Duration.ofSeconds(20))).as("does not wait for the first").isTrue();
        assertThat(kept.getAndSet(false)).isTrue();
        assertThat(first.isAlive()).isTrue();

        try (CapturedLog log = new CapturedLog()) {
            first.interrupt();
            assertThat(first.join(Duration.ofSeconds(20))).isTrue();
            assertThat(kept).isTrue();
            assertThat(log.lines("Some handlers ignored the interrupt")).as("this one reacts").isEmpty();
        }
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE identifier = 'k' AND node_id IS NULL")).isEqualTo(1);
    }

    @Test
    void whatAlsoFailsWhenAStartIsUndoneIsKept() throws Exception {
        HikariDataSource own = TestDb.create(4);
        TopicExtension fails = new TopicExtension() {
            @Override
            public String name() {
                return "fails";
            }

            @Override
            public void onStart(ExtensionContext context) {
                own.close(); // so that the node can't end its lease
                throw new IllegalStateException("can't start");
            }
        };
        try (own; Varde varde = Varde.builder(own).nodeName("n").migrateSchema(false).listenNotifications(false)
                .internalTopic(topic("undone")).extension(fails).build()) {
            assertThatThrownBy(varde::start).hasStackTraceContaining("can't start")
                .satisfies(e -> assertThat(e.getSuppressed()).hasSize(1));
        }
    }

    /** When the connection ends because Postgres crashed, commits may be gone that it had not flushed. */
    @Test
    void aNodeThatStopsHearingSuspectsThatItLostTasks() throws Exception {
        try (VardeEngine varde = (VardeEngine) node().internalTopic(topic("hears")).listenNotifications(true)
                .heartbeatInterval(Duration.ofMinutes(1)).nodeLease(Duration.ofMinutes(5)).build()) {
            varde.start();
            TestDb.await(varde::isListening);
            varde.lease.suspectLost = false;
            varde.lifecycle.bus.close(); // for good, so that it doesn't hear again in between
            TestDb.await(() -> varde.lease.suspectLost);
        }
    }

    @Test
    void anInterruptWhileALoopEndsIsKept() throws Exception {
        CountDownLatch ended = new CountDownLatch(1);
        Thread loop = Thread.ofVirtual().start(() -> {
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                ended.countDown();
            }
        });
        Thread.currentThread().interrupt();
        EngineLifecycle.stopLoop(loop);
        assertThat(Thread.interrupted()).isTrue();
        assertThat(ended.await(20, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void whoAsksForTheTopicsDoesNotKeepTheNodeFromStarting() throws Exception {
        try (Varde varde = node().internalTopic(topic("asked")).build()) {
            assertThat(((VardeEngine) varde).registeredTopicNames()).containsExactly("asked");
            assertThat(Thread.ofPlatform().daemon().start(varde::start).join(Duration.ofSeconds(20))).isTrue();
        }
    }

    // ---- interceptors ----

    @SuppressWarnings("unchecked")
    private static Task<String> task(long id, String topic, String payload) {
        return (Task<String>) Proxy.newProxyInstance(Task.class.getClassLoader(), new Class<?>[] { Task.class },
            (_, method, _) -> switch (method.getName()) {
                case "id" -> id;
                case "topic" -> topic;
                case "payload" -> payload;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    @Test
    void aTaskInterceptorMayChangeTheTaskButNotForAnother() throws Exception {
        List<String> ran = new ArrayList<>();
        TaskHandler<String> handler = task -> {
            ran.add("handler " + task.payload());
            return Decision.success();
        };
        TaskInterceptor outer = (_, next) -> {
            ran.add("outer");
            return next.proceed();
        };
        Task<String> original = task(1, "mail", "v");
        EngineLifecycle.wrap(handler, List.of(outer, (_, next) -> next.proceed(task(1, "mail", "decoded")))).handle(original);
        assertThat(ran).containsExactly("outer", "handler decoded");

        for (Task<String> other : List.of(task(2, "mail", "v"), task(1, "sms", "v"))) {
            assertThatThrownBy(() -> EngineLifecycle.wrap(handler, List.<TaskInterceptor>of((_, next) -> next.proceed(other))).handle(original))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("TaskInterceptor must preserve task id and topic (mail#1 -> " + other.topic() + "#" + other.id() + ")");
        }
        assertThat(ran).hasSize(2);
    }

    @Test
    void aBatchInterceptorKeepsTheTasksAndTheirOrder() throws Exception {
        List<String> ran = new ArrayList<>();
        BatchHandler<String> handler = tasks -> {
            tasks.forEach(task -> ran.add(task.payload()));
            return tasks.stream().collect(Collectors.toMap(Task::id, _ -> Decision.success()));
        };
        Task<String> a = task(1, "mail", "a");
        Task<String> b = task(2, "mail", "b");
        assertThat(replacing(handler, List.of(task(1, "mail", "A"), task(2, "mail", "B"))).handle(List.of(a, b))).hasSize(2);
        assertThat(ran).containsExactly("A", "B");
        assertThatThrownBy(() -> replacing(handler, List.of(a)).handle(List.of(a, b))).isInstanceOf(IllegalArgumentException.class)
            .hasMessage("BatchInterceptor must preserve batch size (2 -> 1)");
        assertThatThrownBy(() -> replacing(handler, List.of(b, a)).handle(List.of(a, b))).isInstanceOf(IllegalArgumentException.class)
            .hasMessage("BatchInterceptor must preserve task identity and order at index 0 (mail#1 -> mail#2)");
        assertThatThrownBy(() -> replacing(handler, List.of(a, a)).handle(List.of(a, b))).isInstanceOf(IllegalArgumentException.class)
            .hasMessage("BatchInterceptor must preserve task identity and order at index 1 (mail#2 -> mail#1)");
        assertThat(ran).hasSize(2);
    }

    private static BatchHandler<String> replacing(BatchHandler<String> handler, List<Task<String>> replacement) {
        return EngineLifecycle.wrap(handler, List.<BatchInterceptor>of((_, next) -> next.proceed(replacement)));
    }

    /** Only the parts that an extension has for a topic are used. */
    @Test
    void anExtensionCanLeaveATopicAlone() throws Exception {
        List<String> seen = new ArrayList<>();
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "x";
            }

            @Override
            public boolean appliesTo(String topic, TopicOptions options) {
                return !topic.equals("alone");
            }

            @Override
            public @Nullable TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                synchronized (seen) {
                    seen.add(topic);
                }
                return topic.equals("none") ? null : (_, next) -> next.proceed();
            }
        };
        try (Varde varde = node().internalTopic(topic("alone")).internalTopic(topic("none")).internalTopic(topic("both")).extension(extension)
                .build()) {
            varde.start();
            assertThat(seen).containsExactlyInAnyOrder("none", "both");
        }
    }

    /** A breakpoint must not end a handler, but whatever the application set itself stays as it is. */
    @Test
    void whatATopicDoesNotSayComesFromTheNode() {
        Retention own = Retention.allOutcomes(Duration.ofDays(2));
        Retention usual = Retention.allOutcomes(Duration.ofDays(3));
        Duration strict = Duration.ofSeconds(5);
        for (boolean debugging : new boolean[] {true, false}) {
            Varde.Builder builder = node().debugging(debugging).defaultRetention(usual);
            Map.of("sets nothing", TopicOptions.builder().build(), "sets retention", TopicOptions.builder().retention(own).build(),
                "sets deadline", TopicOptions.builder().batchDeadline(strict).build(),
                "sets both", TopicOptions.builder().retention(own).batchDeadline(strict).build())
                .forEach((name, options) -> builder.internalTopic(InternalTopic.of(name, TestDb.STRING, options, _ -> Decision.success())));
            try (VardeEngine varde = (VardeEngine) builder.build()) {
                varde.start();
                Duration deadline = debugging ? Debugger.DEADLINE : TopicOptions.DEFAULT_BATCH_DEADLINE;
                Map<String, TopicOptions> topics = varde.lifecycle.workerTopics;
                assertThat(topics.get("sets nothing")).returns(usual, TopicOptions::retention).returns(deadline, TopicOptions::batchDeadline);
                assertThat(topics.get("sets retention")).returns(own, TopicOptions::retention).returns(deadline, TopicOptions::batchDeadline);
                assertThat(topics.get("sets deadline")).returns(usual, TopicOptions::retention).returns(strict, TopicOptions::batchDeadline);
                assertThat(topics.get("sets both")).returns(own, TopicOptions::retention).returns(strict, TopicOptions::batchDeadline);
            }
        }
    }

    @Test
    void anExtensionSeesThePoolAndWhichTopicsRunBatches() {
        AtomicReference<ExtensionContext> context = new AtomicReference<>();
        TopicExtension looks = new TopicExtension() {
            @Override
            public String name() {
                return "looks";
            }

            @Override
            public void onStart(ExtensionContext started) {
                context.set(started);
            }
        };
        try (Varde varde = node().extension(looks).internalTopic(topic("single")).internalTopic(InternalTopic.producerOnly("out", TestDb.STRING, null))
                .internalTopic(InternalTopic.batch("batch", TestDb.STRING, TopicOptions.defaults(), _ -> Map.of())).build()) {
            varde.start();
            assertThat(context.get().poolUsage().orElseThrow().maximumSize()).isEqualTo(4);
            assertThat(List.of("batch", "single", "out", "unknown")).map(context.get()::isBatchTopic)
                .containsExactly(true, false, false, false);
        }
    }

    /** Heartbeats, deadlines and notifications must not wait for each other. */
    @Test
    void aNodeThatRunsTasksHasAThreadForEachOfItsTimers() {
        for (boolean processes : new boolean[] {true, false}) {
            Varde.Builder builder = node().internalTopic(topic("timers"));
            try (VardeEngine varde = (VardeEngine) (processes ? builder : builder.producerOnly()).build()) {
                varde.start();
                assertThat(varde.lifecycle.timers()).isInstanceOfSatisfying(ScheduledThreadPoolExecutor.class,
                    timers -> assertThat(timers.getCorePoolSize()).isEqualTo(processes ? 3 : 1));
            }
        }
    }

    private interface Mailer extends ClaimContext {}

    private static InternalTopic<String> batchThatNeedsAMailer(List<ClaimContextRegistration<?>> has, List<Object> found) {
        return InternalTopic.batch("batch", TestDb.STRING, TopicOptions.defaults(), new BatchHandler<>() {
            @Override
            public Map<Long, Decision> handle(List<Task<String>> batch) {
                found.add(batch.getFirst().findContext(Mailer.class));
                return Map.of();
            }

            @Override
            public List<ClaimContextRegistration<?>> localContexts() {
                return has;
            }

            @Override
            public Set<Class<?>> requiredContexts() {
                return Set.of(Mailer.class);
            }
        });
    }

    @Test
    void aBatchHandlerBringsItsOwnContextsAndSaysWhichItNeeds() throws Exception {
        Mailer mailer = new Mailer() {};
        List<Object> found = new CopyOnWriteArrayList<>();
        try (Varde varde = node().internalTopic(batchThatNeedsAMailer(List.of(ClaimContextRegistration.of(Mailer.class, (_, _) -> mailer)), found))
                .build()) {
            varde.start();
            varde.push(TaskDraft.ofInternal("batch", TestDb.STRING, "k", "v"));
            TestDb.await(() -> !found.isEmpty());
            assertThat(found).containsExactly(Optional.of(mailer));
        }
        try (Varde varde = node().internalTopic(batchThatNeedsAMailer(List.of(), found)).build()) {
            assertThatThrownBy(varde::start).isInstanceOf(IllegalStateException.class).hasMessage("The handler on topic 'batch' uses "
                + Mailer.class.getName() + ", but no ClaimContextRegistration provides it for this topic");
        }
    }

    /** An observer never fails what it observes, wherever the context of a task is put in place. */
    @Test
    void theContextOfAnObserverMayFail() {
        List<String> heard = new ArrayList<>();
        VardeObserver observer = new VardeObserver() {
            @Override
            public ContextSnapshot captureContext() {
                return () -> {
                    heard.add("attached");
                    return () -> {
                        heard.add("closed");
                        throw new IllegalStateException("simulated");
                    };
                };
            }
        };
        try (VardeEngine varde = (VardeEngine) node().producerOnly().observer(observer).build()) {
            varde.captureContext().attach().close();
        }
        assertThat(heard).containsExactly("attached", "closed");
        try (VardeEngine varde = (VardeEngine) node().producerOnly().build()) {
            assertThat(varde.captureContext()).isSameAs(VardeObserver.ContextSnapshot.NOOP);
        }
    }

    @Test
    void aPushMayHaveASubtypeOfWhatTheHandlerTakes() {
        try (VardeEngine varde = (VardeEngine) node().producerOnly()
                .internalTopic(InternalTopic.producerOnly("text", TypeRef.of(CharSequence.class), null)).build()) {
            varde.start();
            assertThat(varde.registeredTopics()).containsExactly("text");
            assertThat(varde.push(TaskDraft.ofInternal("text", TestDb.STRING, "sub", "v")).taskId()).isPositive();
            assertThatThrownBy(() -> varde.push(TaskDraft.ofInternal("text", TypeRef.of(byte[].class), "sub", new byte[1])))
                .isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith("Payload type mismatch for topic 'text'");
        }
    }

    /** Its loops are told, and need not be interrupted after a second. */
    @Test
    void aNodeWithNothingToDoStopsAtOnce() throws Exception {
        long fastest = Long.MAX_VALUE;
        for (int i = 0; i < 5 && fastest > TimeUnit.MILLISECONDS.toNanos(900); i++) { // the machine may be slow now and then
            VardeEngine varde = (VardeEngine) node().internalTopic(InternalTopic.of("quiet", TestDb.STRING,
                TopicOptions.builder().pollInterval(Duration.ofHours(1)).build(), _ -> Decision.success())).build();
            varde.start();
            Thread poll = Objects.requireNonNull(varde.lifecycle.idlePoll);
            TestDb.await(() -> varde.workers.values().stream().noneMatch(TopicWorker::isBusy) && poll.getState() == Thread.State.TIMED_WAITING);
            long start = System.nanoTime();
            varde.close();
            fastest = Math.min(fastest, System.nanoTime() - start);
        }
        assertThat(Duration.ofNanos(fastest)).isLessThan(Duration.ofMillis(900));
    }
}
