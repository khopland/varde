package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import static org.assertj.core.api.Assertions.assertThat;

/** What {@link WakeUpBus} sends to other nodes, everything announced in a window once and together, and how it listens. */
class WakeUpBusThrottleTest {

    private static HikariDataSource ds;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon(true).factory());
    private final List<String> woken = new CopyOnWriteArrayList<>();
    private final List<String> payloads = new ArrayList<>();
    private Connection listener;
    private WakeUpBus bus;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.createEmpty(3);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @BeforeEach
    void listen() throws SQLException {
        listener = ds.getConnection();
        try (Statement st = listener.createStatement()) {
            st.execute("LISTEN bus");
        }
        bus = new WakeUpBus(ds, "bus", 42, true, false, WakeUpBus.LISTEN_CHECK, scheduler, (gate, topic) -> woken.add((gate ? "g" : "") + topic), () -> { });
    }

    @AfterEach
    void close() throws SQLException {
        bus.close();
        scheduler.shutdownNow();
        listener.close();
    }

    @Test
    void aBurstGoesOutInAFewPayloadsThatNameEachTopicOnce() throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < 10_000; i++) {
            bus.announce(i % 100, false);
        }
        bus.announce(7, true);
        Set<String> expected = IntStream.range(0, 100).mapToObj(Integer::toString).collect(Collectors.toCollection(HashSet::new));
        expected.add("g7");
        TestDb.await(() -> topics().containsAll(expected));
        long windows = (System.nanoTime() - start) / WakeUpBus.COALESCE_WINDOW.toNanos();

        assertThat(new HashSet<>(topics())).isEqualTo(expected);
        assertThat(payloads).hasSizeLessThanOrEqualTo((int) windows + 2)
            .allSatisfy(p -> assertThat(p.substring(3).split(",")).doesNotHaveDuplicates());
        assertThat(woken).as("workers here do not wait for the window").hasSize(10_001);
    }

    @Test
    void announcementsDuringAFlushAreNotLost() throws Exception {
        try (var threads = Executors.newFixedThreadPool(8)) {
            for (int t = 0; t < 8; t++) {
                int base = t * 4_000;
                threads.submit(() -> IntStream.range(base, base + 4_000).forEach(id -> bus.announce(id, false)));
            }
        }
        TestDb.await(() -> new HashSet<>(topics()).size() == 32_000);
        assertThat(topics()).as("each announcement once").hasSize(32_000);
    }

    @Test
    void aPayloadFromAnotherNodeWakesItsTopics() {
        bus.receive("7:1,2,g3,x");
        bus.receive("42:5");
        bus.receive("nonsense");
        assertThat(woken).containsExactly("1", "2", "g3");
    }

    @Test
    void aClosedBusStillWakesWorkersHere() throws Exception {
        bus.close();
        bus.announce(1, false);
        scheduler.shutdown();
        assertThat(woken).containsExactly("1");
        assertThat(topics()).isEmpty();
    }

    @Test
    void aListenerHearsAtOnceAndStopsWithoutWaiting() throws Exception {
        try (WakeUpBus other = listening(ds, "own")) {
            assertThat(other.usesDirectListenConnection()).isTrue();
            long start = System.nanoTime();
            TestDb.query(ds, "SELECT 1 FROM pg_notify('own', '42:5')");
            TestDb.await(() -> woken.contains("5"));
            other.close();
            TestDb.await(() -> !other.isListening());
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(WakeUpBus.LISTEN_WAIT);
        }
        TestDb.await(() -> sessions("LISTEN own") == 0);
    }

    @Test
    void aListenerOnAPooledConnectionGivesItBackIntact() throws Exception {
        AtomicReference<Connection> physical = new AtomicReference<>();
        DataSource unknownPool = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class},
            (_, method, args) -> {
                if (method.getName().equals("isWrapperFor")) {
                    return false;
                }
                Connection conn = (Connection) method.invoke(ds, args);
                physical.set((Connection) conn.unwrap(PGConnection.class));
                return conn;
            });
        WakeUpBus other = listening(unknownPool, "pooled");
        assertThat(other.usesDirectListenConnection()).isFalse();
        other.close();
        TestDb.await(() -> !other.isListening() && ds.getHikariPoolMXBean().getActiveConnections() == 1); // that of this test

        try (Statement st = physical.get().createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM pg_listening_channels()")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isZero();
        }
    }

    @Test
    void aConnectionThatTheNetworkDropsSilentlyIsReplaced() throws Exception {
        URI database = URI.create(ds.getJdbcUrl().substring("jdbc:".length()));
        try (SilentNetwork network = new SilentNetwork(database.getPort()); HikariDataSource through = new HikariDataSource()) {
            through.setJdbcUrl("jdbc:postgresql://localhost:" + network.port() + database.getPath());
            through.setUsername("postgres");
            through.setMaximumPoolSize(1);
            WakeUpBus other = listening(through, "far", Duration.ofMillis(100));
            assertThat(other.usesDirectListenConnection()).isTrue();
            network.drop();
            TestDb.await(() -> {
                notify("far", "7:5");
                return woken.contains("5");
            });
            other.close();
        }
    }

    private static void notify(String channel, String payload) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("NOTIFY " + channel + ", '" + payload + "'");
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private WakeUpBus listening(DataSource dataSource, String channel) throws InterruptedException {
        return listening(dataSource, channel, WakeUpBus.LISTEN_CHECK);
    }

    private WakeUpBus listening(DataSource dataSource, String channel, Duration check) throws InterruptedException {
        WakeUpBus other = new WakeUpBus(dataSource, channel, 43, false, true, check, scheduler, (_, topic) -> woken.add("" + topic), () -> { });
        TestDb.await(other::isListening);
        return other;
    }

    private static long sessions(String lastStatement) {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query = '"
                + lastStatement + "'");
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }

    private List<String> topics() {
        try {
            for (PGNotification note : listener.unwrap(PGConnection.class).getNotifications(1)) {
                payloads.add(note.getParameter());
            }
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
        return payloads.stream().flatMap(p -> Arrays.stream(p.substring(p.indexOf(':') + 1).split(","))).toList();
    }
}
