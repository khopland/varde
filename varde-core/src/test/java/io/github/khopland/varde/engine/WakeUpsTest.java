package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.ReviveOptions;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Which nodes look for a new task. Polls are an hour apart, so a task that nobody was told of would not run. */
class WakeUpsTest {

    private static final int NODES = 4;

    private HikariDataSource ds;
    private final List<VardeEngine> nodes = new ArrayList<>();
    private final AtomicInteger claims = new AtomicInteger();
    private final AtomicInteger notifies = new AtomicInteger();
    private final AtomicInteger completions = new AtomicInteger();
    /** A claim goes in the same call as the completion before it. */
    private final AtomicInteger completionsAlone = new AtomicInteger();
    private final Set<String> ran = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(40);
    }

    @AfterEach
    void closePool() {
        nodes.forEach(VardeEngine::close);
        ds.close();
    }

    private VardeEngine worker(int concurrency, TaskHandler<String> handler) {
        return worker(concurrency, Duration.ZERO, handler);
    }

    private VardeEngine worker(int concurrency, Duration batchWait, TaskHandler<String> handler) {
        JdbcProbe probe = new JdbcProbe();
        probe.before = sql -> {
            boolean claims = sql.contains("max_concurrency_per_key AS cap");
            boolean completes = sql.contains("width_bucket"); // only in complete.sql: housekeeping deletes from the queue too
            this.claims.addAndGet(claims ? 1 : 0);
            completions.addAndGet(completes ? 1 : 0);
            completionsAlone.addAndGet(completes && !claims ? 1 : 0);
            notifies.addAndGet(sql.contains("pg_notify") ? 1 : 0);
        };
        TopicOptions options = TopicOptions.builder().concurrency(concurrency).pollInterval(Duration.ofHours(1)).batchWait(batchWait).build();
        return start(Varde.builder(probe.wrap(ds)).nodeName("w" + nodes.size())
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, handler)));
    }

    private VardeEngine start(Varde.Builder builder) {
        VardeEngine node = (VardeEngine) builder.migrateSchema(false).heartbeatInterval(Duration.ofMinutes(1)).nodeLease(Duration.ofMinutes(5)).build();
        nodes.add(node);
        node.start();
        return node;
    }

    private VardeEngine web() {
        return web(TopicOptions.defaults());
    }

    private VardeEngine web(@Nullable TopicOptions options) {
        return start(Varde.builder(ds).nodeName("web").producerOnly()
            .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, options)));
    }

    private void awaitIdle(List<VardeEngine> workers) throws InterruptedException {
        TestDb.await(() -> workers.stream().allMatch(node -> node.isListening()
            && node.workers.values().stream().noneMatch(TopicWorker::isBusy)));
    }

    private static void push(VardeEngine node, String name) {
        node.push(TaskDraft.ofInternal("mail", TestDb.STRING, name, name));
    }

    private Decision run(String name) {
        ran.add(name);
        return Decision.success();
    }

    @Test
    void onlyOneNodeLooksForATask() throws Exception {
        List<VardeEngine> workers = IntStream.range(0, NODES).mapToObj(_ -> worker(16, task -> run(task.payload()))).toList();
        VardeEngine web = web();
        awaitIdle(workers);
        claims.set(0);
        int tasks = 40;
        for (int i = 0; i < tasks; i++) {
            String name = "t" + i;
            push(i % 2 == 0 ? web : workers.getFirst(), name);
            TestDb.await(() -> ran.contains(name));
        }
        awaitIdle(workers);
        // One to find the task and one with its commit, and now and then one more for what those went by, or a poll that saw the
        // task just before it was claimed. When all nodes looked, it was more than NODES for each task
        assertThat(claims.get()).isLessThan(tasks * NODES);
    }

    @Test
    void aNodeWithoutRoomPassesItsTasksOn() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        List<VardeEngine> workers = IntStream.range(0, NODES).mapToObj(_ -> worker(1, task -> {
            ran.add(task.payload());
            release.await(60, TimeUnit.SECONDS);
            return Decision.success();
        })).toList();
        VardeEngine web = web();
        awaitIdle(workers);
        try {
            // Each takes a node's only place, so the later ones are mostly offered to a node that has none
            for (int i = 0; i < NODES; i++) {
                push(web, "t" + i);
                int count = i + 1;
                TestDb.await(() -> ran.size() == count);
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void manyTasksGoToManyNodes() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        Set<String> busy = ConcurrentHashMap.newKeySet();
        List<VardeEngine> workers = IntStream.range(0, NODES).mapToObj(i -> worker(8, task -> {
            ran.add(task.payload());
            busy.add("w" + i);
            release.await(60, TimeUnit.SECONDS);
            return Decision.success();
        })).toList();
        VardeEngine web = web();
        awaitIdle(workers);
        try {
            web.pushAll(IntStream.range(0, 8 * NODES).mapToObj(i -> TaskDraft.ofInternal("mail", TestDb.STRING, "t" + i, "t" + i)).toList());
            TestDb.await(() -> ran.size() == 8 * NODES);
            assertThat(busy).hasSize(NODES);
        } finally {
            release.countDown();
        }
    }

    @Test
    void aPushOnTheCallersConnectionWakesNobodyBeforeItIsToldOfTheCommit() throws Exception {
        // SINGULAR, as a slot of a FIFO topic looks again by itself soon after a claim
        TopicOptions options = TopicOptions.builder().ordering(Ordering.SINGULAR).concurrency(1).pollInterval(Duration.ofHours(1)).build();
        VardeEngine worker = start(Varde.builder(ds).nodeName("worker")
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> run(task.payload())))
            .internalTopic(InternalTopic.of("other", TestDb.STRING, options, task -> run(task.payload()))));
        VardeEngine web = start(Varde.builder(ds).nodeName("web").producerOnly()
            .internalTopic(InternalTopic.producerOnly("other", TestDb.STRING, options)));
        awaitHeard(worker, web, "before");
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = worker.on(conn);
            pusher.push(TaskDraft.ofInternal("mail", TestDb.STRING, "in-tx", "in-tx"));
            conn.commit();
            awaitHeard(worker, web, "after");
            assertThat(ran).as("committed but not announced yet").containsOnly("before", "after");

            pusher.afterCommit();
            TestDb.await(() -> ran.contains("in-tx"));
            awaitIdle(List.of(worker));

            conn.setAutoCommit(true);
            worker.on(conn).push(TaskDraft.ofInternal("mail", TestDb.STRING, "auto-commit", "auto-commit"));
            TestDb.await(() -> ran.contains("auto-commit"));
        }
    }

    /** Notifications come in order, so the worker has also acted on all that were sent before this one. */
    private void awaitHeard(VardeEngine worker, VardeEngine web, String name) throws InterruptedException {
        awaitIdle(List.of(worker));
        web.push(TaskDraft.ofInternal("other", TestDb.STRING, name, name));
        TestDb.await(() -> ran.contains(name));
        awaitIdle(List.of(worker));
    }

    /** It fills up with every task, and passes on that there may be more. */
    @Test
    void aNodeDoesNotPassTasksOnToItself() throws Exception {
        List<String> heard = new CopyOnWriteArrayList<>();
        VardeEngine worker = worker(1, task -> run(task.payload()));
        awaitIdle(List.of(worker));
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("LISTEN " + worker.config.schema().notifyChannel());
            int before = notifies.get();
            for (int i = 0; i < 5; i++) {
                String name = "t" + i;
                push(worker, name);
                TestDb.await(() -> ran.contains(name));
                awaitIdle(List.of(worker));
            }
            TestDb.await(() -> notifies.get() > before);
            st.execute("NOTIFY " + worker.config.schema().notifyChannel() + ", 'last'");
            while (!heard.contains("last")) {
                for (PGNotification each : conn.unwrap(PGConnection.class).getNotifications(1_000)) {
                    heard.add(each.getParameter());
                }
            }
        }
        assertThat(heard).containsExactly("last");
    }

    /** They look twice a minute by themselves, so they need not hear of what is due later. */
    @Test
    void aNodeWithoutHousekeepingTellsTheOthersWhatIsDueSoon() throws Exception {
        VardeEngine web = web();
        List<Instant> due = new ArrayList<>();
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("LISTEN " + web.config.schema().notifyChannel());
            TaskDraft.Builder<String> draft = TaskDraft.ofInternal("mail", TestDb.STRING, "k", "k").toBuilder();
            web.push(draft.delay(Duration.ofHours(1)).build());
            web.push(draft.delay(Duration.ofSeconds(20)).build());
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (due.isEmpty() && System.nanoTime() < end) {
                for (PGNotification each : conn.unwrap(PGConnection.class).getNotifications(1_000)) {
                    Stream.of(each.getParameter().replaceFirst("^\\d+:", "").split(",")).filter(token -> token.startsWith("d"))
                        .forEach(token -> due.add(Instant.ofEpochMilli(Long.parseLong(token.substring(1)))));
                }
            }
        }
        assertThat(due).singleElement().satisfies(at -> assertThat(at).isBefore(web.now().plusSeconds(21)));
    }

    @Test
    void aNodeThatRunsItsOwnTaskTellsNobody() throws Exception {
        TopicOptions options = TopicOptions.builder().concurrency(16).pollInterval(Duration.ofHours(1)).build();
        List<VardeEngine> workers = IntStream.range(0, 2).mapToObj(i -> start(Varde.builder(ds).nodeName("w" + i)
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> run(task.payload())))
            .internalTopic(InternalTopic.producerOnly("away", TestDb.STRING, null)))).toList();
        awaitIdle(workers);
        VardeEngine first = workers.getFirst();
        List<String> heard = new ArrayList<>();
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("LISTEN " + first.config.schema().notifyChannel());
            push(first, "own");
            first.push(TaskDraft.ofInternal("away", TestDb.STRING, "k", "v")); // of this it has to tell
            TestDb.await(() -> first.topicIds.get("away") != null);
            String away = ":" + first.topicIds.get("away");
            while (heard.stream().noneMatch(note -> note.endsWith(away))) {
                for (PGNotification each : conn.unwrap(PGConnection.class).getNotifications(1_000)) {
                    if (!each.getParameter().endsWith(":e")) { // how a node finds out whether it hears anything
                        heard.add(each.getParameter());
                    }
                }
            }
        }
        assertThat(heard).hasSize(1);
        TestDb.await(() -> ran.contains("own"));
    }

    @Test
    void theFollowUpOfADeadLetterRunsOnAnotherNode() throws Exception {
        TopicOptions options = TopicOptions.builder().pollInterval(Duration.ofHours(1)).build();
        VardeEngine fails = start(Varde.builder(ds).nodeName("fails")
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options.toBuilder().onDeadLetter(TopicRef.of("undo", String.class)).build(),
                _ -> Decision.deadLetter("no use")))
            .internalTopic(InternalTopic.producerOnly("undo", TestDb.STRING, null)));
        VardeEngine undoes = start(Varde.builder(ds).nodeName("undoes")
            .internalTopic(InternalTopic.of("undo", TestDb.STRING, options, task -> run(task.payload()))));
        awaitIdle(List.of(fails, undoes));
        push(fails, "t");
        TestDb.await(() -> ran.contains("t"));
    }

    /** Only what nobody else was told of is passed on, and that once. */
    @Test
    void aNodeThatIsHeldBackPassesOnOnlyWhatItAloneWasTold() throws Exception {
        ClosedGate closed = new ClosedGate();
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        VardeEngine node = start(Varde.builder(ds).nodeName("node").extension(closed)
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> run(task.payload()))));
        awaitIdle(List.of(node));
        TopicWorker<?> mail = node.workers.values().iterator().next();
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("LISTEN " + node.config.schema().notifyChannel());
            lookTwice(mail, closed);
            assertThat(toldOf(mail, node, conn, 1)).as("nobody told it anything").isZero();
            mail.wakeAlone();
            assertThat(toldOf(mail, node, conn, 2)).isOne();
            lookTwice(mail, closed);
            assertThat(toldOf(mail, node, conn, 3)).as("the others know").isZero();
        }
    }

    private static void lookTwice(TopicWorker<?> worker, ClosedGate closed) throws InterruptedException {
        for (int i = 0; i < 2; i++) {
            int before = closed.asked.get();
            worker.wakeAll();
            TestDb.await(() -> closed.asked.get() > before && !worker.isBusy());
        }
    }

    /** How often the node has told others of the topic until now. It sends the mark with that, or after it. */
    private static long toldOf(TopicWorker<?> worker, VardeEngine node, Connection conn, int mark) throws SQLException {
        Objects.requireNonNull(node.lifecycle.bus).announceDue(Instant.ofEpochMilli(mark));
        List<String> tokens = new ArrayList<>();
        while (!tokens.contains("d" + mark)) {
            for (PGNotification each : conn.unwrap(PGConnection.class).getNotifications(1_000)) {
                tokens.addAll(List.of(each.getParameter().substring(each.getParameter().indexOf(':') + 1).split(",")));
            }
        }
        return tokens.stream().filter(token -> token.equals(String.valueOf(worker.topicId))).count();
    }

    /** A pod that was killed is picked until its lease ends. */
    @Test
    void theOthersLookLaterInCaseTheNodeThatWasToldIsGone() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        VardeEngine web = web();
        awaitIdle(List.of(worker));
        TestDb.update(ds, "INSERT INTO varde.node (id, name, topics, started_at, heartbeat_at, expires_at) OVERRIDING SYSTEM VALUE "
            + "SELECT -i, 'gone', NULL, now(), now(), now() + interval '1 hour' FROM generate_series(1, 30) i");
        for (int i = 0; i < 3; i++) {
            push(web, "t" + i);
        }
        TestDb.await(() -> ran.size() == 3);
    }

    @Test
    void aTaskThatEndsBringsNoClaimIfNothingCameSinceTheLast() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        awaitIdle(List.of(worker));
        // A claim that starts where the last one ended can't know that it found all, and only some start at the front
        for (int i = 0; completionsAlone.get() == 0; i++) {
            String name = "t" + i;
            assertThat(i).isLessThan(10_000);
            push(worker, name);
            TestDb.await(() -> ran.contains(name));
            awaitIdle(List.of(worker));
        }
    }

    @Test
    void aTaskThatCameWhileThereWasNoRoomRunsWhenThereIs() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        VardeEngine worker = worker(1, task -> {
            ran.add(task.payload());
            release.await(60, TimeUnit.SECONDS);
            return Decision.success();
        });
        awaitIdle(List.of(worker));
        push(worker, "first");
        TestDb.await(() -> ran.contains("first"));
        push(worker, "second");
        release.countDown();
        TestDb.await(() -> ran.contains("second"));
    }

    @Test
    void aTaskThatRetriesAtOnceIsClaimedAgain() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        VardeEngine worker = worker(16, _ -> runs.incrementAndGet() < 3
            ? Decision.retryAfter(Duration.ZERO, new IllegalStateException("again")) : Decision.success());
        awaitIdle(List.of(worker));
        push(worker, "t");
        TestDb.await(() -> runs.get() == 3);
    }

    @Test
    void tasksGatherUntilThereAreEnoughForABatch() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        VardeEngine web = web(gathering(Duration.ofSeconds(30)));
        awaitIdle(List.of(worker));
        claims.set(0);
        for (int i = 0; i < 4; i++) {
            push(web, "t" + i);
        }
        assertThat(ran).isEmpty();
        assertThat(claims).hasValue(0);
        push(web, "t4");
        TestDb.await(() -> ran.size() == 5);
    }

    @Test
    void anUrgentTaskTakesTheOthersAlong() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        VardeEngine web = web(gathering(Duration.ofSeconds(30)));
        awaitIdle(List.of(worker));
        push(web, "t");
        assertThat(ran).isEmpty();
        web.push(urgent("now"));
        TestDb.await(() -> ran.size() == 2);
    }

    @Test
    void aTaskThatStaysAloneRunsWhenItsTimeIsUp() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        VardeEngine web = web(gathering(Duration.ofMillis(20)));
        awaitIdle(List.of(worker));
        push(web, "t0");
        TestDb.await(() -> ran.contains("t0"));
        push(web, "t1");
        TestDb.await(() -> ran.contains("t1"));
    }

    @Test
    void aNodeThatStopsTellsOfTheTasksThatStillGather() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        VardeEngine web = web(gathering(Duration.ofSeconds(30)));
        awaitIdle(List.of(worker));
        push(web, "t");
        web.close();
        TestDb.await(() -> ran.contains("t"));
    }

    @Test
    void tasksThatFinishGatherToo() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        VardeEngine worker = worker(10, Duration.ofSeconds(30), task -> {
            if (task.payload().equals("slow")) {
                release.await(60, TimeUnit.SECONDS);
            }
            return run(task.payload());
        });
        VardeEngine web = web();
        awaitIdle(List.of(worker));
        completions.set(0);
        long start = System.nanoTime();
        web.pushAll(IntStream.range(0, 9).mapToObj(i -> i == 0 ? "slow" : "t" + i)
            .map(name -> TaskDraft.ofInternal("mail", TestDb.STRING, name, name)).toList());
        try {
            // For longer than those of a claim wait for each other anyway
            TestDb.await(() -> ran.size() == 8 && System.nanoTime() - start > TimeUnit.MILLISECONDS.toNanos(50));
            assertThat(completions).hasValue(0);
        } finally {
            release.countDown();
        }
        awaitIdle(List.of(worker));
        assertThat(completions).hasValue(1);
    }

    @Test
    void anUrgentTaskThatFinishedDoesNotWaitForTheOthers() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        VardeEngine worker = worker(10, Duration.ofSeconds(30), task -> {
            if (task.payload().equals("slow")) {
                release.await(60, TimeUnit.SECONDS);
            }
            return run(task.payload());
        });
        VardeEngine web = web();
        awaitIdle(List.of(worker));
        completions.set(0);
        web.pushAll(List.of(TaskDraft.ofInternal("mail", TestDb.STRING, "slow", "slow"), urgent("now")));
        try {
            TestDb.await(() -> completions.get() == 1);
            assertThat(ran).containsExactly("now");
        } finally {
            release.countDown();
        }
    }

    private static TaskDraft<String> urgent(String name) {
        return TaskDraft.ofInternal("mail", TestDb.STRING, name, name).toBuilder().priority(1).build();
    }

    private static TopicOptions gathering(Duration wait) {
        return TopicOptions.builder().batchSize(5).batchWait(wait).build();
    }

    /** Two topics whose slots look only when they are told, as those of a FIFO topic look again by themselves after a claim. */
    private VardeEngine twoTopics(TopicOptions.Builder mail, TaskHandler<String> handler) {
        TopicOptions other = TopicOptions.builder().ordering(Ordering.SINGULAR).pollInterval(Duration.ofHours(1)).build();
        return start(Varde.builder(ds).nodeName("worker")
            .internalTopic(InternalTopic.of("mail", TestDb.STRING,
                mail.ordering(Ordering.SINGULAR).pollInterval(Duration.ofHours(1)).build(), handler))
            .internalTopic(InternalTopic.of("other", TestDb.STRING, other, task -> run(task.payload()))));
    }

    @Test
    void nobodyLooksWhileTasksGather() throws Exception {
        TopicOptions.Builder gathers = TopicOptions.builder().batchSize(5).batchWait(Duration.ofSeconds(30));
        VardeEngine worker = twoTopics(gathers, task -> run(task.payload()));
        VardeEngine web = web(gathers.build());
        awaitHeard(worker, web, "before");
        push(web, "of another node");
        push(worker, "its own");
        awaitHeard(worker, web, "after");
        assertThat(ran).containsOnly("before", "after");
    }

    @Test
    void tasksGatherAgainAfterARestart() throws Exception {
        VardeEngine worker = worker(16, task -> run(task.payload()));
        VardeEngine web = web(gathering(Duration.ofSeconds(1)));
        awaitIdle(List.of(worker));
        push(web, "before");
        web.close();
        TestDb.await(() -> ran.contains("before"));
        web.start();
        push(web, "after");
        TestDb.await(() -> ran.contains("after"));
    }

    /** The database picks a node by the topics that it had when it started. */
    @Test
    void aNodeThatWasToldOfATopicThatItDoesNotRunPassesItOn() throws Exception {
        VardeEngine worker = worker(1, task -> run(task.identifier()));
        VardeEngine web = web(null);
        awaitIdle(List.of(worker));
        TestDb.update(ds, "INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, content_type, payload)"
            + " SELECT nextval('varde.task_id_seq'), id, now(), now(), 'k', 'json', '\"sql\"' FROM varde.topic WHERE name = 'mail'");
        web.wakeUps.wakeAlone(worker.topicIds.get("mail"));
        TestDb.await(() -> ran.contains("k"));
    }

    @Test
    void aNodeLooksAWhileAfterAnotherOneWasTold() throws Exception {
        VardeEngine worker = twoTopics(TopicOptions.builder(), task -> run(task.payload()));
        awaitIdle(List.of(worker));
        TopicWorker<?> mail = worker.workers.get(worker.topicIds.get("mail"));
        TestDb.await(() -> {
            long before = System.nanoTime();
            worker.wakeUps.toldAnother(mail.topicId);
            long after = System.nanoTime();
            long next = mail.nextPoll().orElseThrow();
            if (next - after > TimeUnit.MINUTES.toNanos(1)) {
                return false; // the poll has come and gone, as this thread was held up
            }
            assertThat(next - before).isGreaterThanOrEqualTo(WakeUps.STANDBY_NANOS);
            assertThat(next - after).isLessThanOrEqualTo(2 * WakeUps.STANDBY_NANOS);
            return true;
        });
    }

    @Test
    void nobodyLooksForATaskThatIsNotDueYet() throws Exception {
        AtomicInteger claims = new AtomicInteger();
        JdbcProbe probe = new JdbcProbe();
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        VardeEngine worker = start(Varde.builder(probe.wrap(ds)).nodeName("worker").listenNotifications(false)
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> run(task.payload()))));
        TestDb.await(() -> worker.workers.values().stream().noneMatch(TopicWorker::isBusy));
        probe.before = sql -> claims.addAndGet(HotPathTest.isClaim(sql) ? 1 : 0);
        TaskDraft.Builder<String> draft = TaskDraft.ofInternal("mail", TestDb.STRING, "k", "k").toBuilder();
        worker.push(draft.delay(Duration.ofHours(1)).build());
        worker.push(draft.runAt(Instant.now().plus(Duration.ofHours(1))).build());
        TestDb.await(() -> worker.workers.values().stream().noneMatch(TopicWorker::isBusy));
        assertThat(claims).hasValue(0);
    }

    @Test
    void aSlotThatWasBusyWhenAnotherNodeWasToldLooksJustAsSoon() throws Exception {
        AtomicReference<VardeEngine> node = new AtomicReference<>();
        JdbcProbe probe = new JdbcProbe();
        TopicOptions options = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofHours(1)).build();
        VardeEngine worker = start(Varde.builder(probe.wrap(ds)).nodeName("worker")
            .internalTopic(InternalTopic.of("mail", TestDb.STRING, options, task -> run(task.payload()))));
        awaitIdle(List.of(worker));
        TopicWorker<?> mail = worker.workers.get(worker.topicIds.get("mail"));
        probe.before = sql -> {
            VardeEngine told = node.get();
            if (told != null && sql.contains("max_concurrency_per_key AS cap")) {
                told.wakeUps.toldAnother(mail.topicId);
            }
        };
        node.set(worker);
        AtomicInteger pushed = new AtomicInteger();
        TestDb.await(() -> {
            OptionalLong next = mail.nextPoll();
            if (next.isPresent() && next.getAsLong() - System.nanoTime() < TimeUnit.MINUTES.toNanos(1)) {
                return true;
            }
            if (next.isPresent()) { // for the first time, or the poll has come and gone
                push(worker, "t" + pushed.incrementAndGet());
            }
            return false;
        });
    }

    /** It has told nobody of the task, as it was going to run it itself. */
    @Test
    void aNodeThatStopsPassesItsOwnTaskOn() throws Exception {
        List<VardeEngine> workers = IntStream.range(0, 2).mapToObj(_ -> worker(1, task -> run(task.payload()))).toList();
        awaitIdle(workers);
        push(workers.getFirst(), "t");
        workers.getFirst().close();
        TestDb.await(() -> ran.contains("t"));
    }

    // ---- what makes a task ready is told, whatever it is ----

    private static TaskDraft<String> delayed(String key) {
        return TaskDraft.ofInternal("mail", TestDb.STRING, key, key).toBuilder().delay(Duration.ofDays(1)).build();
    }

    @Test
    void theLastTaskOfABatchCanBeCancelledOrReplaced() throws Exception {
        VardeEngine worker = twoTopics(TopicOptions.builder().replaceable(true), task -> run(task.payload()));
        VardeEngine web = web(null);
        awaitHeard(worker, web, "before");
        web.batches().pushAll("cancelled", List.of(delayed("c")), TaskDraft.ofInternal("mail", TestDb.STRING, "done", "all cancelled"));
        assertThat(web.cancelPending("mail", "c")).isEqualTo(1);
        TestDb.await(() -> ran.contains("all cancelled"));
        awaitHeard(worker, web, "between");

        web.batches().pushAll("replaced", List.of(delayed("r")), TaskDraft.ofInternal("mail", TestDb.STRING, "done", "all replaced"));
        web.push(delayed("r").toBuilder().insertion(Insertion.REPLACE_WAITING).build());
        TestDb.await(() -> ran.contains("all replaced"));
    }

    @Test
    void aTaskRunsOnceItsSignalComes() throws Exception {
        SignalRef<String> paid = SignalRef.of(TopicRef.of("mail", String.class), "paid", String.class);
        VardeEngine worker = twoTopics(TopicOptions.builder().replaceable(true), task -> {
            ran.add(task.payload() + " " + (task.signal(paid) instanceof Signal.Received<String>(String how) ? how : "waits"));
            return ran.contains("order by card") ? Decision.success() : Decision.waitFor(paid, Duration.ofDays(1));
        });
        VardeEngine web = web(null);
        awaitIdle(List.of(worker));
        push(web, "order");
        TestDb.await(() -> ran.contains("order waits"));
        awaitHeard(worker, web, "between");
        assertThat(web.signal(paid, "order", "by card")).isEqualTo(1);
        TestDb.await(() -> ran.contains("order by card"));
        assertThatThrownBy(() -> web.signal(paid, "a\0b", "by card")).isInstanceOf(IllegalArgumentException.class)
            .hasMessage("identifier must not contain NUL characters");
    }

    @Test
    void aTaskThatIsMergedOrWasDueLongAgoRunsAtOnce() throws Exception {
        VardeEngine worker = twoTopics(TopicOptions.builder(), task -> run(task.payload()));
        VardeEngine web = web(null);
        awaitHeard(worker, web, "before");
        web.push(TaskDraft.ofInternal("mail", TestDb.STRING, "m", "merged").toBuilder().coalesce((a, b) -> a + b).build());
        TestDb.await(() -> ran.contains("merged"));
        awaitHeard(worker, web, "between");
        web.push(TaskDraft.ofInternal("mail", TestDb.STRING, "p", "past").toBuilder().runAt(Instant.now().minusSeconds(60)).build());
        TestDb.await(() -> ran.contains("past"));
    }

    /** The housekeeper has just looked, and would look again half a minute later. */
    @Test
    void tasksThatAreRevivedAtARateStartInTime() throws Exception {
        AtomicBoolean fails = new AtomicBoolean(true);
        VardeEngine worker = twoTopics(TopicOptions.builder(), task -> fails.get()
            ? Decision.deadLetter(new IllegalStateException("simulated")) : run(task.payload()));
        push(worker, "t");
        TestDb.await(() -> worker.admin().topic("mail").deadLetters(10).size() == 1);
        awaitIdle(List.of(worker));
        fails.set(false);
        assertThat(worker.admin().tasks(TaskSelector.builder("mail").limit(10).build())
            .revive(ReviveOptions.atRate(2).withStartAt(Instant.now().plusMillis(500))).revived()).isEqualTo(1);
        TestDb.await(() -> ran.contains("t"));
        assertThat(worker.admin().history().ofTopic("mail", null, 1).getFirst().detail()).isEqualTo("at 2.00/s (burst 1)");
    }
}
