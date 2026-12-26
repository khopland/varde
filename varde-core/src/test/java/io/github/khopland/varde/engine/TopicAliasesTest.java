package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.TopicInUseException;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A topic that gets another name keeps what is in it. */
class TopicAliasesTest {

    private HikariDataSource ds;
    /** What ran, as the topic that ran it and the task's identifier. */
    private final List<String> ran = new CopyOnWriteArrayList<>();
    private final Map<Long, String> keys = new ConcurrentHashMap<>();

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(12);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private static TopicOptions options(String... aliases) {
        return options(Ordering.FIFO, aliases);
    }

    private static TopicOptions options(Ordering ordering, String... aliases) {
        return TopicOptions.builder().ordering(ordering).concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).forever())
            .aliases(aliases).build();
    }

    private Decision run(Task<String> task) {
        ran.add(task.topic() + " " + task.identifier());
        keys.put(task.id(), task.idempotencyKey());
        return Decision.success();
    }

    private VardeEngine node(String topic, TopicOptions options) {
        return node(InternalTopic.of(topic, TestDb.STRING, options, this::run));
    }

    @SafeVarargs
    private VardeEngine node(InternalTopic<String>... topics) {
        Varde.Builder builder = Varde.builder(ds).migrateSchema(false).listenNotifications(false);
        for (InternalTopic<String> topic : topics) {
            builder.internalTopic(topic);
        }
        return (VardeEngine) builder.build();
    }

    private VardeEngine start(String topic, TopicOptions options) {
        VardeEngine node = node(topic, options);
        node.start();
        return node;
    }

    private static PushResult push(Varde varde, String topic, String key) {
        return varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, key, "v"));
    }

    private void awaitEmptyQueue() throws InterruptedException {
        TestDb.awaitQuery(ds, "SELECT count(*) FROM varde.run_queue", 0);
    }

    private long rows(String condition) throws SQLException {
        return TestDb.query(ds, "SELECT count(*) FROM varde.topic WHERE " + condition);
    }

    @ParameterizedTest
    @EnumSource(Ordering.class)
    void aRenamedTopicKeepsItsTasksInOrder(Ordering ordering) throws Exception {
        TestDb.seed(ds, "old", options(ordering), "a", "a", "a");
        try (VardeEngine node = start("new", options(ordering, "old"))) {
            awaitEmptyQueue();
            push(node, "old", "b");
            push(node, "new", "c");
            awaitEmptyQueue();
        }
        assertThat(ran).containsExactly("new a", "new a", "new a", "new b", "new c");
        List<Long> ids = keys.keySet().stream().sorted().toList();
        assertThat(ids).allSatisfy(id -> assertThat(keys.get(id)).startsWith("old:"));
        assertThat(rows("true")).isOne();
    }

    @Test
    void aTaskKeepsItsIdempotencyKeyBetweenAttempts() throws Exception {
        long task = TestDb.seed(ds, "old", options(), "a").getFirst();
        try (VardeEngine before = node(InternalTopic.of("old", TestDb.STRING, options(), t -> {
            keys.put(-t.id(), t.idempotencyKey());
            throw new IllegalStateException("not yet");
        }))) {
            before.start();
            TestDb.await(() -> keys.containsKey(-task));
        }
        try (VardeEngine node = start("new", options("old"))) {
            awaitEmptyQueue();
        }
        assertThat(keys.get(task)).isNotNull().isEqualTo(keys.get(-task));
    }

    @Test
    void deadLettersComeAlong() throws Exception {
        long task = TestDb.seed(ds, "old", options(), "a").getFirst();
        try (VardeEngine before = node(InternalTopic.of("old", TestDb.STRING, options(), _ -> Decision.deadLetter(new IllegalStateException("no"))))) {
            before.start();
            awaitEmptyQueue();
        }
        try (VardeEngine node = start("new", options("old"))) {
            assertThat(node.admin().topic("new").stats().deadLetter()).isOne();
            assertThat(node.admin().find(task).orElseThrow().topic()).isEqualTo("new");
        }
    }

    @Test
    void nodesOfBothVersionsRunTheTopicWhileItIsDeployed() throws Exception {
        try (VardeEngine before = start("old", options()); VardeEngine producer = node(); VardeEngine node = start("new", options("old"))) {
            producer.start();
            for (int i = 0; i < 20; i++) {
                push(before, "old", "k" + i);
                push(producer, "old", "k" + i);
                push(node, "new", "k" + i);
            }
            awaitEmptyQueue();
            assertThat(ran).hasSize(60);
            assertThat(keys.values()).allSatisfy(key -> assertThat(key).startsWith("old:"));
            assertThat(rows("true")).isOne();
        }
    }

    @Test
    void theVersionBeforeCanBeStartedAgain() throws Exception {
        start("new", options("old")).close();
        TestDb.seed(ds, "new", options("old"), "a");
        try (VardeEngine before = start("old", options())) {
            push(before, "old", "b");
            awaitEmptyQueue();
        }
        assertThat(ran).containsExactly("old a", "old b");
        assertThat(rows("name = 'new'")).as("not renamed back").isOne();
        assertThat(rows("true")).isOne();
    }

    @Test
    void aTopicCanBeRenamedAgainAndBack() throws Exception {
        TestDb.seed(ds, "a", options(), "1");
        start("b", options("a")).close();
        start("c", options("b", "a")).close();
        start("b", options("a")).close();
        assertThat(rows("name = 'c' AND first_name = 'a' AND aliases = '{a,b}'")).isOne();
        start("a", options("c")).close();
        assertThat(rows("name = 'a' AND first_name = 'a' AND aliases = '{b,c}'")).isOne();
        assertThat(rows("true")).isOne();
    }

    @ParameterizedTest
    @EnumSource(Ordering.class)
    void whatAnEarlierRenameLeftBehindMovesOver(Ordering ordering) throws Exception {
        TopicOptions renamed = options(ordering, "old");
        TestDb.seed(ds, "old", options(ordering), "a", "a", "b");
        start("new", options(ordering)).close();
        try (VardeEngine producer = node()) {
            producer.start();
            long id = push(producer, "old", "later").taskId();
            TestDb.update(ds, "UPDATE varde.run_queue SET stage = 2, claims = 1, failures = 1 WHERE task_id = " + id);
            try (VardeEngine node = start("new", renamed)) {
                node.housekeeper.sweep();
                awaitEmptyQueue();
                assertThat(ran.stream().filter(task -> task.endsWith("a"))).containsExactly("new a", "new a");
                assertThat(ran).containsExactlyInAnyOrder("new a", "new a", "new b", "new later");
                assertThat(keys.values()).allSatisfy(key -> assertThat(key).startsWith("old:"));
                push(node, "new", "own");
                // It knows the old topic by its id
                push(producer, "old", "late");
                TestDb.await(() -> ran.contains("new own"));
                node.housekeeper.sweep();
                awaitEmptyQueue();
                assertThat(ran).endsWith("new late");
                assertThat(keys.values()).filteredOn(key -> key.startsWith("new:")).hasSize(1);
                assertThat(node.health().topicIssues()).isEmpty();
            }
        }
    }

    @Test
    void theHistoryOfAMergedTopicMovesOver() throws Exception {
        TestDb.seed(ds, "old", options(), "a", "b");
        try (VardeEngine before = node(InternalTopic.of("old", TestDb.STRING, options(), _ -> Decision.deadLetter(new IllegalStateException("no"))))) {
            before.start();
            awaitEmptyQueue();
        }
        start("new", options()).close();
        try (VardeEngine node = start("new", options("old"))) {
            node.housekeeper.sweep();
            assertThat(node.admin().topic("new").stats().deadLetter()).isEqualTo(2);
            String empty = node.admin().cluster().topics().stream().map(topic -> topic.name()).filter(name -> name.startsWith("old~"))
                .findFirst().orElseThrow();
            assertThat(node.admin().topic(empty).delete()).isPresent();
            for (var dead : node.admin().topic("new").deadLetters(10)) {
                node.admin().tasks(dead.taskId()).revive();
            }
            awaitEmptyQueue();
            assertThat(ran).containsExactlyInAnyOrder("new a", "new b");
            assertThat(keys.values()).allSatisfy(key -> assertThat(key).startsWith("old:"));
        }
    }

    @Test
    void aTaskWhoseDeduplicationKeyIsTakenMovesWithoutIt() throws Exception {
        TestDb.seed(ds, "old", options(), "a", "b");
        TestDb.seed(ds, "new", options(), "c");
        TestDb.update(ds, "UPDATE varde.run_queue SET dedup_key = CASE identifier WHEN 'b' THEN 'y' ELSE 'x' END");
        try (VardeEngine node = node(InternalTopic.producerOnly("new", TestDb.STRING, options("old")))) {
            node.start();
            node.housekeeper.sweep();
            assertThat(TestDb.query(ds, "SELECT count(DISTINCT topic_id) FROM varde.run_queue")).isOne();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE identifier = 'a' AND dedup_key IS NULL")).isOne();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE identifier = 'b' AND dedup_key = 'y'")).isOne();
        }
    }

    @Test
    void aTopicThatANodeStillHandlesOrThatIsPausedDoesNotMove() throws Exception {
        TestDb.seed(ds, "new", options(), "n");
        String left = "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name LIKE 'old~%'";
        try (VardeEngine before = node(InternalTopic.of("old", TestDb.STRING, options(), _ -> {
            throw new IllegalStateException("retry");
        })); VardeEngine node = node("new", options("old"))) {
            before.start();
            push(before, "old", "a");
            node.start();
            node.housekeeper.sweep();
            assertThat(TestDb.query(ds, left)).isOne();
            // Paused first: the node sweeps by itself too, and may move the topic once nothing handles it
            TestDb.update(ds, "UPDATE varde.topic SET paused_at = now() WHERE name LIKE 'old~%'");
            before.close();
            node.housekeeper.sweep();
            assertThat(TestDb.query(ds, left)).isOne();
            TestDb.update(ds, "UPDATE varde.topic SET paused_at = NULL");
            node.housekeeper.sweep();
            awaitEmptyQueue();
            assertThat(ran).contains("new a");
        }
    }

    @Test
    void aTopicMadeAgainWithTheOldNameIsMerged() throws Exception {
        try (VardeEngine node = start("new", options("old"))) {
            // As a node on 0.3 does. In one statement, or the node's own sweep can rename the topic in between
            assertThat(TestDb.update(ds, "WITH made AS (INSERT INTO varde.topic (name) VALUES ('old') RETURNING id) "
                + "INSERT INTO varde.run_queue (task_id, created_at, run_at, topic_id, identifier) "
                + "SELECT nextval('varde.task_id_seq'), now(), now(), id, 'b' FROM made")).isOne();
            push(node, "old", "a");
            node.housekeeper.sweep();
            awaitEmptyQueue();
            assertThat(ran).containsExactlyInAnyOrder("new a", "new b");
            assertThat(rows("name = 'old'")).isZero();
        }
    }

    @Test
    void aRetryThatAStoppedNodeLeftBehindRunsAsSoonAsItMoved() throws Exception {
        try (VardeEngine node = start("new", options("old"))) {
            push(node, "new", "first");
            awaitEmptyQueue();
            // The housekeeper has nothing to do for half a minute now, and does not know of this one
            node.housekeeper.sweep();
            TestDb.update(ds, "WITH made AS (INSERT INTO varde.topic (name) VALUES ('old') RETURNING id) "
                + "INSERT INTO varde.run_queue (task_id, created_at, run_at, topic_id, identifier, stage, claims, failures) "
                + "SELECT nextval('varde.task_id_seq'), now(), now(), id, 'retry', 2, 1, 1 FROM made");
            node.housekeeper.sweep();
            awaitEmptyQueue();
            assertThat(ran).containsExactly("new first", "new retry");
        }
    }

    @Test
    void nodesThatStartTogetherRenameItOnce() throws Exception {
        TestDb.seed(ds, "old", options(), "a", "b", "c");
        List<VardeEngine> nodes = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            nodes.add(node("new", options("old", "older")));
        }
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> starts = new ArrayList<>();
            nodes.forEach(node -> starts.add(threads.submit(node::start)));
            for (Future<?> start : starts) {
                start.get();
            }
            awaitEmptyQueue();
        } finally {
            nodes.forEach(VardeEngine::close);
        }
        assertThat(ran).hasSize(3);
        assertThat(rows("name = 'new' AND aliases = '{old,older}'")).isOne();
        assertThat(rows("true")).isOne();
    }

    @Test
    void saysWhatIsWrongWithAnAlias() {
        InternalTopic<String> old = InternalTopic.of("old", TestDb.STRING, options(), this::run);
        try (VardeEngine node = node(old, InternalTopic.of("new", TestDb.STRING, options("old"), this::run))) {
            assertThatThrownBy(node::start).isInstanceOf(VardeSetupException.class).hasMessageContaining("\"old\"");
        }
        try (VardeEngine node = node("new", options("new"))) {
            assertThatThrownBy(node::start).isInstanceOf(VardeSetupException.class);
        }
        start("new", options("old")).close();
        try (VardeEngine node = node("other", options("old"))) {
            assertThatThrownBy(node::start).isInstanceOf(VardeSetupException.class).hasMessageContaining("add \"new\"");
        }
        try (VardeEngine node = node(old, InternalTopic.of("new", TestDb.STRING, options(), this::run))) {
            assertThatThrownBy(node::start).isInstanceOf(VardeSetupException.class).hasMessageContaining("names of the same topic");
        }
        assertThatThrownBy(() -> options("with~tilde")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anOldNameDoesNotDeleteTheTopic() {
        start("new", options("old")).close();
        try (VardeEngine node = node()) {
            node.start();
            assertThatThrownBy(() -> node.admin().topic("old").delete()).isInstanceOf(TopicInUseException.class).hasMessageContaining("'new'");
            assertThat(node.admin().topic("new").delete()).isPresent();
        }
    }
}
