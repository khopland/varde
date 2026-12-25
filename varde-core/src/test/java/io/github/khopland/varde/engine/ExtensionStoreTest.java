package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Statements of an extension and its pushes: all or nothing, in one round trip, and the worker hears of the tasks. */
class ExtensionStoreTest {

    private static final String TOPIC = "work";
    private static final Sql REGISTER = Sql.load("node/register");

    private final JdbcProbe probe = new JdbcProbe();
    private final CountDownLatch handled = new CountDownLatch(1);
    private final Queue<TaskEvent> events = new ConcurrentLinkedQueue<>();
    private HikariDataSource ds;
    private Varde varde;
    private ExtensionStore store;
    private TransactionBinding.@Nullable ActiveTransaction open;

    /** The worker polls once an hour, so it only finds what it is told of. */
    @BeforeEach
    void start() throws Exception {
        ds = TestDb.create(10);
        List<ExtensionContext> context = new ArrayList<>();
        varde = Varde.builder(probe.wrap(ds)).nodeName("n").migrateSchema(false).listenNotifications(false)
            .transactionBinding(() -> Optional.ofNullable(open)).observer(new VardeObserver() {
                @Override
                public void onEvent(TaskEvent event) {
                    events.add(event);
                }
            })
            .internalTopic(InternalTopic.of(TOPIC, TestDb.STRING,
                TopicOptions.builder().pollInterval(Duration.ofHours(1)).build(), _ -> {
                    handled.countDown();
                    return Decision.success();
                }))
            .internalTopic(InternalTopic.producerOnly("other", TestDb.STRING, TopicOptions.defaults()))
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "test";
                }

                @Override
                public void onStart(ExtensionContext started) {
                    context.add(started);
                }
            }).build();
        varde.start();
        store = ExtensionStore.of(context.getFirst());
    }

    @AfterEach
    void stop() {
        varde.close();
        ds.close();
    }

    @Test
    void statementsAndPushesTakeOneRoundTrip() throws Exception {
        varde.push(draft("other", "warm-up"));
        varde.push(draft(TOPIC, "warm-up"));
        assertThat(handled.await(20, TimeUnit.SECONDS)).isTrue();
        List<ExtensionStore.Push> pushes = List.of(store.prepare(draft(TOPIC, "a")), store.prepare(draft("other", "b")),
            store.prepare(draft("other", "c")));
        Thread self = Thread.currentThread();
        AtomicInteger roundTrips = new AtomicInteger();
        probe.before = _ -> roundTrips.addAndGet(Thread.currentThread() == self ? 1 : 0);
        probe.onCommit = probe.before;

        List<Long> nodes = store.write(List.of(register("x", 1), register("y", 1)), pushes, results -> List.of(
            results.list(rs -> rs.getLong(1)).getFirst(), results.list(rs -> rs.getLong(1)).getFirst()));

        assertThat(roundTrips).hasValue(1);
        assertThat(nodes).doesNotHaveDuplicates().hasSize(2);
        assertThat(count("node", "name IN ('x', 'y')")).isEqualTo(2);
        assertThat(count("run_queue", "identifier IN ('b', 'c')")).isEqualTo(2);
        assertThat(events).filteredOn(TaskEvent.Pushed.class::isInstance).extracting(event -> ((TaskEvent.Pushed) event).identifier())
            .containsExactlyInAnyOrder("warm-up", "warm-up", "a", "b", "c");
    }

    @Test
    void aFailedStatementPushesNothing() {
        for (TaskDraft<String> draft : List.of(draft("other", "a"), deduplicated("a"))) {
            assertThatThrownBy(() -> store.write(List.of(register("x", 1), register("x", Long.MAX_VALUE)),
                List.of(store.prepare(draft)), ExtensionStoreTest::skipTwo)).isInstanceOf(VardeException.class);
        }
        assertThat(count("node", "name = 'x'")).isZero();
        assertThat(count("run_queue", "true")).isZero();
    }

    @Test
    void aPushWithADeduplicationKeyIsPartOfTheTransaction() {
        assertThat(store.push(deduplicated("a")).status()).isEqualTo(PushResult.Status.ENQUEUED);
        store.write(List.of(register("x", 1)), List.of(store.prepare(deduplicated("a")), store.prepare(draft("other", "b"))),
            results -> results.list(rs -> 1));

        assertThat(count("node", "name = 'x'")).isOne();
        assertThat(count("run_queue", "identifier = 'a'")).as("the key is taken").isOne();
        assertThat(count("run_queue", "identifier = 'b'")).isOne();
    }

    @Test
    void aWriteThatIsTriedAgainAnnouncesItsPushesOnce() {
        List<String> announced = new ArrayList<>();
        ((VardeEngine) varde).testHooks().addPushCaptureListener((topic, _, _) -> announced.add(topic));
        Thread self = Thread.currentThread();
        AtomicInteger inserts = new AtomicInteger();
        probe.before = sql -> {
            if (Thread.currentThread() == self && sql.contains("INSERT INTO varde.run_queue") && inserts.getAndIncrement() == 1) {
                throw new SQLException("try again", "40001");
            }
        };
        store.write(List.of(), List.of(store.prepare(deduplicated("a")), store.prepare(draft(TOPIC, "b"))), _ -> null);
        assertThat(inserts).as("both topics, twice").hasValue(4);
        assertThat(announced).containsExactly("other", TOPIC);
        assertThat(count("run_queue", "identifier = 'a'")).isOne();
    }

    @Test
    void aNodeThatIsClosedWritesNothing() {
        ExtensionStore.Push push = store.prepare(draft("other", "a"));
        varde.close();
        assertThatThrownBy(() -> store.write(List.of(), List.of(push), _ -> null)).isInstanceOf(VardeException.class)
            .hasMessageContaining("this node is fenced or closing");
        assertThat(count("run_queue", "true")).isZero();
    }

    @Test
    void readsOnAConnectionOfItsOwn() {
        assertThat(store.list(store.sql(Sql.load("topic/find", "lock", "")).set("names", List.of("other")), rs -> rs.getString("name")))
            .containsExactly("other");
    }

    @Test
    void aTopicThatWasDeletedIsMadeAgain() {
        varde.push(draft("other", "a"));
        update("DELETE FROM varde.run_queue");
        update("DELETE FROM varde.topic WHERE name = 'other'");

        store.write(List.of(), List.of(store.prepare(draft("other", "b"))), _ -> null);

        assertThat(count("run_queue", "identifier = 'b'")).isOne();
        assertThat(count("topic", "name = 'other'")).isOne();
    }

    @Test
    void theCallersConnectionDecidesWhenItCommits() throws Exception {
        assertThat(store.isJoined()).isFalse();
        List<String> announced = new ArrayList<>();
        ((VardeEngine) varde).testHooks().addPushCaptureListener((topic, _, _) -> announced.add(topic));
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            ExtensionStore joined = store.on(conn);
            assertThat(joined.isJoined()).isTrue();
            joined.write(List.of(register("x", 1)), List.of(joined.prepare(draft(TOPIC, "a"))), results -> results.list(rs -> 1));
            assertThat(joined.<Long>one(joined.sql(REGISTER).set("name", "x").set("topics", null).set("lease_ms", 1L), rs -> rs.getLong(1))).isNotNull();
            assertThat(count("node", "name = 'x'")).isZero();

            conn.commit();
            assertThat(count("node", "name = 'x'")).isEqualTo(2);
            assertThat(announced).as("nobody said that it committed").isEmpty();
            joined.committed();
            assertThat(announced).containsExactly(TOPIC);
            assertThat(handled.await(20, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void joinsTheTransactionOfTheThread() throws Exception {
        assertThat(store.joined()).isSameAs(store);
        List<Runnable> afterCommit = new ArrayList<>();
        try (Connection conn = ds.getConnection()) {
            conn.setAutoCommit(false);
            open = new TransactionBinding.ActiveTransaction() {
                @Override
                public Optional<Connection> connection() {
                    return Optional.of(conn);
                }

                @Override
                public void afterCommit(Runnable action) {
                    afterCommit.add(action);
                }
            };
            ExtensionStore joined = store.joined();
            assertThat(joined.isJoined()).isTrue();
            joined.write(List.of(), List.of(joined.prepare(draft(TOPIC, "a"))), _ -> null);
            assertThat(count("run_queue", "true")).isZero();
            open = null;
            conn.commit();
            afterCommit.forEach(Runnable::run);
            assertThat(handled.await(20, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static TaskDraft<String> draft(String topic, String key) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, key, "v");
    }

    private static TaskDraft<String> deduplicated(String key) {
        return draft("other", key).toBuilder().dedupKey(key).build();
    }

    private Db.Call register(String name, long leaseMs) {
        return store.sql(REGISTER).set("name", name).set("topics", null).set("lease_ms", leaseMs);
    }

    private static @Nullable Void skipTwo(Db.Results results) throws SQLException {
        results.skip();
        results.skip();
        return null;
    }

    private long count(String table, String condition) {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM varde." + table + " WHERE " + condition);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private void update(String sql) {
        try {
            TestDb.update(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
