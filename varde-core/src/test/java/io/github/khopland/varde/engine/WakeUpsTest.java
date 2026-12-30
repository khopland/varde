package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Which nodes look for a new task. Polls are an hour apart, so a task that nobody was told of would not run. */
class WakeUpsTest {

    private static final int NODES = 4;

    private HikariDataSource ds;
    private final List<VardeEngine> nodes = new ArrayList<>();
    private final AtomicInteger claims = new AtomicInteger();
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
        JdbcProbe probe = new JdbcProbe();
        probe.before = sql -> claims.addAndGet(sql.contains("max_concurrency_per_key AS cap") ? 1 : 0);
        TopicOptions options = TopicOptions.builder().concurrency(concurrency).pollInterval(Duration.ofHours(1)).build();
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
        return start(Varde.builder(ds).nodeName("web").producerOnly()
            .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, TopicOptions.defaults())));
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
}
