package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What docs/guarantees.md promises in "In short", as plainly as it says it. Some of the promises have their test elsewhere;
 * the table there links to all of them.
 */
class GuaranteesTest {

    private static final Duration LIMIT = Duration.ofSeconds(30);

    static final TopicRef<String> PROMISED_TOPIC = TopicRef.of("promised", String.class);
    interface PromisedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PROMISED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20)).retryPolicy(quick());
        }
    }

    static final TopicRef<String> FOLLOW_UP_TOPIC = TopicRef.of("follow-up", String.class);
    interface FollowUpTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return FOLLOW_UP_TOPIC; }
    }

    static final TopicRef<String> IN_LINE_TOPIC = TopicRef.of("in-line", String.class);
    interface InLineTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return IN_LINE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder options) {
            options.ordering(Ordering.SINGULAR).concurrency(6).batchSize(4).pollInterval(Duration.ofMillis(20)).retryPolicy(quick());
        }
    }

    private static RetryPolicy quick() {
        return RetryPolicy.exponential(Duration.ofMillis(5), Duration.ofMillis(5)).attempts(100);
    }

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    private final List<Varde> nodes = new ArrayList<>();
    private final List<String> ran = new CopyOnWriteArrayList<>();

    @AfterEach
    void close() {
        nodes.forEach(Varde::close);
        db.close();
    }

    private Varde node(DataSource dataSource, TopicHandler<?>... handlers) {
        Varde.Builder builder = Varde.builder(dataSource).nodeName("node-" + nodes.size()).migrateSchema(false)
            .heartbeatInterval(Duration.ofMillis(100)).nodeLease(Duration.ofSeconds(1));
        for (TopicHandler<?> handler : handlers) {
            builder.handler(handler);
        }
        Varde varde = builder.build();
        nodes.add(varde);
        varde.start();
        return varde;
    }

    private void drain() {
        VardeTester.of(nodes.toArray(Varde[]::new)).awaitIdle(LIMIT);
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = db.dataSource().getConnection(); Statement statement = conn.createStatement()) {
            statement.execute(sql);
        }
    }

    /** What {@code written} holds, once per row. */
    private List<String> written() throws SQLException {
        try (Connection conn = db.dataSource().getConnection(); Statement statement = conn.createStatement();
             var rows = statement.executeQuery("SELECT entry FROM written ORDER BY entry")) {
            List<String> out = new ArrayList<>();
            while (rows.next()) {
                out.add(rows.getString(1));
            }
            return out;
        }
    }

    private static void write(Connection conn, String entry) throws SQLException {
        try (var insert = conn.prepareStatement("INSERT INTO written (entry) VALUES (?)")) {
            insert.setString(1, entry);
            insert.executeUpdate();
        }
    }

    private Instant databaseTime() throws SQLException {
        try (Connection conn = db.dataSource().getConnection(); Statement statement = conn.createStatement();
             var row = statement.executeQuery("SELECT clock_timestamp()")) {
            row.next();
            return row.getObject(1, OffsetDateTime.class).toInstant();
        }
    }

    @Test
    void aPushRunsIfItsTransactionCommitsAndOnlyThen() throws Exception {
        Varde varde = node(db.dataSource(), (PromisedTopic) task -> {
            ran.add(task.identifier());
            return Decision.success();
        });
        List<String> committed = new ArrayList<>();
        try (Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            for (int i = 0; i < 40; i++) {
                Varde.Pusher pusher = varde.on(conn);
                pusher.push(TaskDraft.of(PROMISED_TOPIC, "order-" + i, "p"));
                if (i % 3 == 0) {
                    conn.rollback();
                } else {
                    conn.commit();
                    pusher.afterCommit();
                    committed.add("order-" + i);
                }
            }
        }
        drain();
        assertThat(ran).containsExactlyInAnyOrderElementsOf(committed);
    }

    /** Stands for a node that is gone: it reaches nothing, and what it runs may still go on for a while. */
    private static DataSource unlessDead(DataSource target, AtomicBoolean dead) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class},
            (_, method, args) -> {
                if (dead.get() && method.getName().equals("getConnection")) {
                    throw new SQLException("no route to host", "08001");
                }
                try {
                    return method.invoke(target, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            });
    }

    @Test
    void whatADeadNodeLeftRunsOnAnother() throws Exception {
        execute("CREATE TABLE written (entry text NOT NULL)");
        AtomicBoolean dead = new AtomicBoolean();
        CountDownLatch release = new CountDownLatch(1);
        List<String> started = new CopyOnWriteArrayList<>();
        Varde dying = node(unlessDead(db.dataSource(), dead), (PromisedTopic) task -> {
            started.add(task.identifier());
            release.await();
            task.onCommit(conn -> write(conn, "dead " + task.identifier()));
            return Decision.success();
        });
        dying.pushAll(IntStream.range(0, 4).mapToObj(i -> TaskDraft.of(PROMISED_TOPIC, "order-" + i, "p")).toList());
        await(() -> !started.isEmpty());
        dead.set(true);
        node(db.dataSource(), (PromisedTopic) task -> {
            task.onCommit(conn -> write(conn, task.identifier()));
            return Decision.success();
        });
        await(() -> written().size() == 4);

        // The first node comes back to life, and finishes what is no longer its own
        dead.set(false);
        release.countDown();
        await(dying::isHealthy);
        drain();
        assertThat(written()).containsExactly("order-0", "order-1", "order-2", "order-3");
    }

    @Test
    void whatATaskCommitsHappensOnceAllOfItOrNothing() throws Exception {
        // Checked when the transaction commits, after everything in it has been written
        execute("CREATE TABLE written (entry text NOT NULL UNIQUE DEFERRABLE INITIALLY DEFERRED)");
        Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
        Varde varde = node(db.dataSource(), (PromisedTopic) task -> {
            int attempt = attempts.computeIfAbsent(task.identifier(), _ -> new AtomicInteger()).incrementAndGet();
            task.push(TaskDraft.of(FOLLOW_UP_TOPIC, task.identifier(), "p"));
            task.onCommit(conn -> write(conn, task.identifier()));
            return switch (attempt) {
                case 1 -> Decision.retry(new IllegalStateException("the handler fails after all"));
                case 2 -> {
                    task.onCommit(_ -> {
                        throw new IllegalStateException("the last write fails");
                    });
                    yield Decision.success();
                }
                case 3 -> {
                    task.onCommit(conn -> write(conn, task.identifier()));
                    yield Decision.success();
                }
                default -> Decision.success();
            };
        }, (FollowUpTopic) task -> {
            ran.add(task.identifier());
            return Decision.success();
        });
        List<String> orders = IntStream.range(10, 40).mapToObj(i -> "order-" + i).toList();
        varde.pushAll(orders.stream().map(order -> TaskDraft.of(PROMISED_TOPIC, order, "p")).toList());
        await(() -> written().size() >= orders.size() && ran.size() >= orders.size());
        drain();
        assertThat(attempts.values()).allSatisfy(count -> assertThat(count).hasValue(4));
        assertThat(written()).isEqualTo(orders);
        assertThat(ran).containsExactlyInAnyOrderElementsOf(orders);
    }

    @Test
    void aDeadLetterPushesItsFollowUpOnce() throws Exception {
        Varde varde = node(db.dataSource(), new PromisedTopic() {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.pollInterval(Duration.ofMillis(20)).retryPolicy(quick().attempts(3)).onDeadLetter(FOLLOW_UP_TOPIC);
            }

            @Override
            public Decision handle(Task<String> task) {
                return switch (task.payload()) {
                    case "fails" -> throw new IllegalStateException("it always fails");
                    case "recovers" -> task.failures() < 2 ? Decision.retry(new IllegalStateException("not yet")) : Decision.success();
                    default -> Decision.deadLetter("no use");
                };
            }
        }, (FollowUpTopic) task -> {
            ran.add(task.identifier() + " " + task.payload());
            return Decision.success();
        });
        List<String> payloads = List.of("fails", "recovers", "gives up");
        varde.pushAll(IntStream.range(0, 30).mapToObj(i -> TaskDraft.of(PROMISED_TOPIC, "order-" + i, payloads.get(i % 3))).toList());
        drain();
        assertThat(ran).containsExactlyInAnyOrderElementsOf(IntStream.range(0, 30).filter(i -> i % 3 != 1)
            .mapToObj(i -> "order-" + i + " " + payloads.get(i % 3)).toList());
    }

    @Test
    void singularRunsOneTaskOfAKeyAtATimeInOrder() throws Exception {
        Map<String, List<String>> succeeded = new ConcurrentHashMap<>();
        Set<String> running = ConcurrentHashMap.newKeySet();
        List<String> overlaps = new CopyOnWriteArrayList<>();
        AtomicInteger attempts = new AtomicInteger();
        for (int i = 0; i < 2; i++) {
            node(db.dataSource(), (InLineTopic) task -> {
                if (!running.add(task.identifier())) {
                    overlaps.add(task.identifier());
                }
                try {
                    Thread.sleep(1); // long enough for another one to get in between
                    if (attempts.incrementAndGet() % 4 == 0) {
                        return Decision.retry(new IllegalStateException("try again"));
                    }
                    succeeded.computeIfAbsent(task.identifier(), _ -> new CopyOnWriteArrayList<>()).add(task.payload());
                    return Decision.success();
                } finally {
                    running.remove(task.identifier());
                }
            });
        }
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int turn = 0; turn < 12; turn++) {
            for (int key = 0; key < 8; key++) {
                drafts.add(TaskDraft.of(IN_LINE_TOPIC, "key-" + key, "turn-" + turn));
            }
        }
        nodes.getFirst().pushAll(drafts);
        await(() -> succeeded.values().stream().mapToInt(List::size).sum() >= drafts.size());
        drain();
        List<String> inOrder = IntStream.range(0, 12).mapToObj(turn -> "turn-" + turn).toList();
        assertThat(succeeded).hasSize(8).allSatisfy((_, turns) -> assertThat(turns).isEqualTo(inOrder));
        assertThat(overlaps).isEmpty();
    }

    @Test
    void nothingStartsBeforeItIsDue() throws Exception {
        Map<String, Instant> due = new ConcurrentHashMap<>();
        List<String> early = new CopyOnWriteArrayList<>();
        Duration backoff = Duration.ofMillis(150);
        Varde varde = node(db.dataSource(), new PromisedTopic() {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.pollInterval(Duration.ofMillis(5)).concurrency(8)
                    .retryPolicy(RetryPolicy.exponential(backoff, backoff).withJitter(0));
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                Instant now = databaseTime();
                Instant promised = due.get(task.identifier());
                if (now.isBefore(promised)) {
                    early.add(task.identifier() + " came " + Duration.between(now, promised) + " early");
                }
                ran.add(task.identifier());
                due.put(task.identifier(), databaseTime().plus(backoff));
                return task.failures() == 0 ? Decision.retry(new IllegalStateException("once more")) : Decision.success();
            }
        });
        Instant start = databaseTime();
        for (int i = 0; i < 20; i++) {
            String identifier = "reminder-" + i;
            Instant at = start.plusMillis(100 + 20L * i);
            due.put(identifier, at);
            varde.push(TaskDraft.builder(PROMISED_TOPIC, identifier).payload("p").runAt(at).build());
        }
        await(() -> ran.size() == 40);
        assertThat(early).isEmpty();
    }

    /** So that the page doesn't go on naming a test that is gone. */
    @Test
    void thePageNamesATestForEachPromise() throws IOException {
        Path docs = Files.isDirectory(Path.of("docs")) ? Path.of("docs") : Path.of("..", "docs");
        String page = Files.readString(docs.resolve("guarantees.md"));
        List<String> promises = page.substring(page.indexOf("## In short"), page.indexOf("## Running more than once")).lines()
            .filter(line -> line.startsWith("|")).skip(2).toList();
        assertThat(promises).hasSizeGreaterThan(5);
        for (String promise : promises) {
            Matcher link = Pattern.compile("\\[`(\\w+)`]\\(([^)]+)\\)").matcher(promise);
            assertThat(link.find()).as("a test in: %s", promise).isTrue();
            do {
                Path test = docs.resolve(link.group(2));
                assertThat(test).exists();
                assertThat(Files.readString(test)).as(link.group(2)).contains("void " + link.group(1) + "(");
            } while (link.find());
        }
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + LIMIT.toNanos();
        while (!condition.holds()) {
            assertThat(System.nanoTime()).as("still waiting").isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
