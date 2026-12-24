package io.github.khopland.varde.engine;

import static io.github.khopland.varde.engine.TestDb.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Nodes whose clock is not the one of the database. The tests set the database's clock, since the node's is the machine's. */
class WrongClockTest {

    private static final Duration HEARTBEAT = Duration.ofMillis(100);
    private static final PayloadCodec<String> CODEC = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "text";
        }

        @Override
        public byte[] encode(String text) {
            return text.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
            String text = new String(bytes, StandardCharsets.UTF_8);
            if (text.equals("unreadable")) {
                throw new IllegalArgumentException("a payload of another version");
            }
            return text;
        }
    };

    private static HikariDataSource ds;
    private static FakeServer server;

    private final AtomicReference<ExtensionContext> context = new AtomicReference<>();
    private final List<Integer> attempts = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
        server = new FakeServer(ds);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    /** Workflows sleep and time out by this clock, and rate limits and circuit breakers wait by it. */
    @ParameterizedTest
    @CsvSource({ "true, -7200", "true, 7200", "false, -7200", "false, 7200" })
    void extensionsSeeTheDatabasesClock(boolean processes, long ahead) throws Exception {
        server.setClock(Duration.ofSeconds(ahead));
        try (Varde _ = node("clock-" + processes + ahead, processes)) {
            assertThat(context.get().clock().instant()).isCloseTo(Instant.now().plusSeconds(ahead), within(1, ChronoUnit.MINUTES));
        }
    }

    /** By the clock of a node that is ahead, a task pushed just now is old. */
    @Test
    void aNewTaskThatThisNodeCannotReadWaitsForOneThatCan() throws Exception {
        server.setClock(Duration.ofHours(-2));
        try (Varde varde = node("clock-unreadable", true)) {
            long task = varde.push(TaskDraft.ofInternal("clock-unreadable", TestDb.STRING, "k", "unreadable")).taskId();
            await(() -> count("SELECT claims FROM varde.run_queue WHERE task_id = " + task) > 0
                && count("SELECT count(*) FROM varde.run_queue WHERE node_id IS NOT NULL") == 0);
            assertThat(count("SELECT failures FROM varde.run_queue WHERE task_id = " + task)).as("counted failures").isZero();
        }
    }

    /** With the old difference between the clocks in mind, the node would sleep half a minute before the retry. */
    @Test
    void aRetryIsOnTimeAfterTheClocksHaveMovedApart() throws Exception {
        server.setClock(Duration.ZERO);
        try (Varde varde = node("clock-jump", true)) {
            varde.push(TaskDraft.ofInternal("clock-jump", TestDb.STRING, "before", "v"));
            await(() -> attempts.size() == 2);
            server.setClock(Duration.ofHours(1));
            await(() -> count("SELECT count(*) FROM varde.node WHERE stopped_at IS NULL AND heartbeat_at > pg_catalog.now() + interval '1 minute'") == 1);
            varde.push(TaskDraft.ofInternal("clock-jump", TestDb.STRING, "after", "v"));
            await(() -> attempts.size() == 4);
        }
    }

    /** What people and metrics see is compared with times that the database wrote, such as when a task was pushed. */
    @ParameterizedTest
    @ValueSource(longs = { -7200, 7200 })
    void eventsAndHealthTellTheDatabasesTime(long ahead) throws Exception {
        server.setClock(Duration.ofSeconds(ahead));
        String topic = "clock-events" + ahead;
        List<TaskEvent.Run> runs = new CopyOnWriteArrayList<>();
        try (Varde varde = node(topic, true, builder -> builder.observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Claimed claimed) {
                    runs.addAll(claimed.runs());
                }
            }
        }))) {
            varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "k", "v"));
            await(() -> !runs.isEmpty());
            Instant now = Instant.now().plusSeconds(ahead);
            assertThat(runs.getFirst().claimedAt()).isCloseTo(now, within(1, ChronoUnit.MINUTES));
            assertThat(runs.getFirst().sincePush()).isLessThan(Duration.ofMinutes(1));
            assertThat(varde.health().lastHeartbeatAt()).isCloseTo(now, within(1, ChronoUnit.MINUTES));
        }
    }

    /** A timer drops what throws, so one error would have left the node with the old time until it stopped. */
    @Test
    void aNodeThatOnlyPushesFollowsTheClockAfterAnError() throws Exception {
        server.setClock(Duration.ZERO);
        JdbcProbe network = new JdbcProbe();
        AtomicInteger failed = new AtomicInteger();
        try (Varde _ = node("clock-error", false, builder -> builder.heartbeatDataSource(network.wrap(ds)))) {
            network.before = _ -> {
                failed.incrementAndGet();
                throw new NoClassDefFoundError("simulated");
            };
            await(() -> failed.get() > 0);
            network.before = JdbcProbe.Hook.NONE;
            server.setClock(Duration.ofHours(1));
            await(() -> context.get().clock().instant().isAfter(Instant.now().plus(Duration.ofMinutes(50))));
        }
    }

    @Test
    void anAnswerThatTookLongSaysOnlyWhatItCouldHaveBeen() {
        DatabaseClock clock = new DatabaseClock();
        Duration took = Duration.ofSeconds(10);
        clock.told(Instant.now().minusSeconds(5), System.nanoTime() - took.toNanos());
        assertThat(clock.now()).as("the time may have passed on the way").isCloseTo(Instant.now(), within(1, ChronoUnit.SECONDS));
        clock.told(Instant.now().minusSeconds(60), System.nanoTime() - took.toNanos());
        assertThat(clock.now()).as("at most the round trip has passed").isCloseTo(Instant.now().minusSeconds(50), within(1, ChronoUnit.SECONDS));
        clock.told(Instant.now().plusSeconds(60), System.nanoTime() - took.toNanos());
        assertThat(clock.now()).as("at least that time").isCloseTo(Instant.now().plusSeconds(60), within(1, ChronoUnit.SECONDS));
    }

    private Varde node(String topic, boolean processes) {
        return node(topic, processes, UnaryOperator.identity());
    }

    private Varde node(String topic, boolean processes, UnaryOperator<Varde.Builder> more) {
        TopicOptions options = TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(300), Duration.ofMillis(300)).attempts(2)).build();
        Varde varde = more.apply(Varde.builder(ds).nodeName(topic).migrateSchema(false).listenNotifications(false).processingEnabled(processes)
            .heartbeatInterval(HEARTBEAT).nodeLease(Duration.ofMinutes(1))
            .codecs(_ -> CODEC)
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "clock";
                }

                @Override
                public void onStart(ExtensionContext started) {
                    context.set(started);
                }
            })
            .internalTopic(InternalTopic.of(topic, String.class, options, task -> {
                attempts.add(task.claimToken());
                return task.claimToken() == 1 ? Decision.retry(new IllegalStateException("simulated")) : Decision.success();
            }))).build();
        varde.start();
        return varde;
    }

    private static long count(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
