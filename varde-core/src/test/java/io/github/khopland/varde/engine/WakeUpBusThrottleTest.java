package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import static org.assertj.core.api.Assertions.assertThat;

/** What {@link WakeUpBus} sends to other nodes, everything announced in a window once and together, and how it listens. */
class WakeUpBusThrottleTest {

    private static HikariDataSource ds;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon(true).factory());
    private final List<String> woken = new CopyOnWriteArrayList<>();
    private final List<String> payloads = new ArrayList<>();
    private final List<String> told = new CopyOnWriteArrayList<>();
    private Connection listener;
    private WakeUpBus bus;

    private final class Node implements WakeUpBus.Node {
        private final long id;

        Node(long id) {
            this.id = id;
        }

        @Override
        public long id() {
            return id;
        }

        @Override
        public void wakeAlone(int topicId) {
            woken.add("alone " + topicId);
        }

        @Override
        public void toldAnother(int topicId) {
            woken.add("another " + topicId);
        }

        @Override
        public void due(Instant runAt) {
            woken.add("due " + runAt.toEpochMilli());
        }

        @Override
        public void tellSome(Connection conn, List<WakeUpBus.Some> topics, List<Integer> nodes) {
            told.add(topics.stream().map(WakeUpBus.Some::topicId).toList() + " " + nodes);
        }
    }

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
        bus = new WakeUpBus(ds, null, "bus", new Node(42), true, false, WakeUpBus.LISTEN_CHECK, scheduler, (gate, topic) -> woken.add((gate ? "g" : "") + topic), () -> { });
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
    void whatIsAnnouncedWhileAFlushWaitsForTheDatabaseGoesOutNext() throws Exception {
        AtomicReference<WakeUpBus> itself = new AtomicReference<>();
        AtomicBoolean first = new AtomicBoolean(true);
        DataSource slow = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, args) -> {
            if (first.getAndSet(false)) {
                itself.get().announce(2, false);
            }
            return method.invoke(ds, args);
        });
        itself.set(new WakeUpBus(slow, null, "bus", new Node(42), true, false, WakeUpBus.LISTEN_CHECK, scheduler, (_, _) -> { }, () -> { }));
        itself.get().announce(1, false);
        TestDb.await(() -> topics().equals(List.of("1", "2")));
    }

    /** Such as what a node gives back as it stops, when its timers have stopped already. */
    @Test
    void whatIsAnnouncedAfterTheEndStillGoesOut() throws Exception {
        CountDownLatch busy = new CountDownLatch(1);
        var _ = scheduler.submit(() -> busy.await(20, TimeUnit.SECONDS));
        bus.announce(1, false);
        bus.close();
        scheduler.shutdownNow();
        bus.announce(2, true);
        assertThat(topics()).isEmpty();
        bus.flushLast(ds);
        TestDb.await(() -> new HashSet<>(topics()).equals(Set.of("1", "g2")));
    }

    @Test
    void whatCouldNotBeSentWhileItClosedStillGoesOut() throws Exception {
        CountDownLatch asked = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        DataSource fails = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, _, _) -> {
            asked.countDown();
            closed.await(20, TimeUnit.SECONDS);
            throw new SQLException("the pool has closed", "XX000");
        });
        WakeUpBus other = new WakeUpBus(fails, null, "bus", new Node(42), true, false, WakeUpBus.LISTEN_CHECK, scheduler, (_, _) -> { }, () -> { });
        other.tellSome(new WakeUpBus.Some(2, false), 1); // first, so that the flush that fails has it
        other.announce(1, false);
        assertThat(asked.await(20, TimeUnit.SECONDS)).isTrue();
        other.close();
        closed.countDown();
        other.flushLast(ds);
        TestDb.await(() -> new HashSet<>(topics()).equals(Set.of("1", "2")));
    }

    @Test
    void theLastFlushKeepsAnInterruptForTheCallerAndLetsOthersFlush() throws Exception {
        bus.close();
        bus.announce(1, false);
        Thread.currentThread().interrupt();
        bus.flushLast(ds);
        assertThat(Thread.interrupted()).isTrue();
        assertThat(topics()).isEmpty();

        Thread.ofVirtual().start(() -> bus.flushLast(ds)).join();
        bus.announce(2, false);
        bus.flushLast(ds);
        TestDb.await(() -> topics().equals(List.of("1", "2")));
    }

    /** Postgres refuses a payload of 8,000 bytes, and then nobody would hear of any of these topics. */
    @Test
    void aPayloadIsNeverTooLong() throws Exception {
        CountDownLatch announced = new CountDownLatch(1);
        var _ = scheduler.submit(() -> announced.await(20, TimeUnit.SECONDS));
        IntStream.range(10_000, 13_000).forEach(id -> bus.announce(id, false));
        announced.countDown();
        TestDb.await(() -> topics().size() == 3_000);
        assertThat(payloads).hasSize(3).allSatisfy(payload -> assertThat(payload).hasSizeLessThan(7_500));
    }

    @Test
    void aPayloadFromAnotherNodeWakesItsTopics() {
        bus.receive("7:1,2,g3,x");
        bus.receive("42:5");
        bus.receive("nonsense");
        bus.receive(":6");
        assertThat(woken).containsExactly("1", "2", "g3");
    }

    @Test
    void tellsOnceWhenTheFirstOfTheDueTasksIs() throws Exception {
        CountDownLatch announced = new CountDownLatch(1);
        var _ = scheduler.submit(() -> announced.await(20, TimeUnit.SECONDS));
        IntStream.of(5_000, 3_000, 4_000).forEach(at -> bus.announceDue(Instant.ofEpochMilli(at)));
        announced.countDown();
        TestDb.await(() -> topics().equals(List.of("d3000")));

        bus.receive("7:d3000,1");
        assertThat(woken).containsExactly("due 3000", "1");
    }

    @Test
    void tellsOnlySomeNodesUnlessAllAreToldAnyway() throws Exception {
        CountDownLatch announced = new CountDownLatch(1);
        var _ = scheduler.submit(() -> announced.await(20, TimeUnit.SECONDS));
        bus.tellSome(new WakeUpBus.Some(1, false), 1);
        bus.tellSome(new WakeUpBus.Some(1, false), 2);
        bus.tellSome(new WakeUpBus.Some(2, false), 1);
        bus.tellAll(2, false);
        announced.countDown();
        TestDb.await(() -> topics().equals(List.of("2")) && told.equals(List.of("[1] [3]")));
        assertThat(woken).isEmpty();
    }

    /** What names them has to fit in one payload. */
    @Test
    void tellsAllNodesOfTheTopicsThatAreTooMany() throws Exception {
        CountDownLatch announced = new CountDownLatch(1);
        var _ = scheduler.submit(() -> announced.await(20, TimeUnit.SECONDS));
        IntStream.rangeClosed(1, 501).forEach(id -> bus.tellSome(new WakeUpBus.Some(id, false), 1));
        announced.countDown();
        TestDb.await(() -> !told.isEmpty() && topics().size() == 1);
        assertThat(told).hasSize(1);
        assertThat(told.getFirst().chars().filter(c -> c == ',').count()).as("500 topics, and for each how many nodes").isEqualTo(2 * 499);
    }

    @Test
    void whatIsForOneNodeWakesOnlyThatOne() {
        bus.receive("7>42:1");
        bus.receive("42>42:2"); // it told itself
        bus.receive("7>8:3");
        bus.receive("42>8:4");
        bus.receive("7>x");
        assertThat(woken).containsExactly("alone 1", "alone 2", "another 3", "another 4");
    }

    /** Nobody heard, so whoever wanted to tell someone has to look itself. */
    @Test
    void looksItselfIfItCouldTellNobody() throws Exception {
        DataSource fails = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, _, _) -> {
            throw new SQLException("the pool has closed", "XX000");
        });
        try (WakeUpBus other = new WakeUpBus(fails, null, "bus", new Node(42), true, false, WakeUpBus.LISTEN_CHECK, scheduler,
                (_, topic) -> woken.add("" + topic), () -> { })) {
            other.tellSome(new WakeUpBus.Some(1, false), 1);
            TestDb.await(() -> woken.equals(List.of("1")));
        }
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aListenerOnAPooledConnectionGivesItBackIntact(boolean autoCommit) throws Exception {
        try (HikariDataSource own = new HikariDataSource()) {
            own.setJdbcUrl(ds.getJdbcUrl());
            own.setUsername("postgres");
            own.setMaximumPoolSize(2);
            own.setAutoCommit(autoCommit);
            UnknownPool pool = new UnknownPool(own);
            String channel = "pooled_" + autoCommit;
            List<String> changes = new CopyOnWriteArrayList<>();
            WakeUpBus other = new WakeUpBus(pool.source, null, channel, new Node(43), false, true, WakeUpBus.LISTEN_CHECK, scheduler,
                (_, topic) -> woken.add("" + topic), () -> changes.add(woken.isEmpty() ? "starts" : "ends"));
            TestDb.await(other::isListening);
            assertThat(other.usesDirectListenConnection()).isFalse();
            notify(channel, "7:5");
            TestDb.await(() -> woken.contains("5"));
            other.close();
            assertThat(other.isListening()).isFalse();
            assertThat(changes).as("whoever polls hears of it").containsExactly("starts", "ends");
            assertThat(pool.modes).isEqualTo(autoCommit ? List.of(true) : List.of(true, false));

            TestDb.await(() -> own.getHikariPoolMXBean().getActiveConnections() == 0);
            try (Connection one = own.getConnection(); Connection two = own.getConnection()) {
                Connection back = one.unwrap(PGConnection.class).getBackendPID() == pool.listenerPid ? one : two;
                assertThat(back.unwrap(PGConnection.class).getBackendPID()).as("nothing broke it").isEqualTo(pool.listenerPid);
                try (Statement st = back.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM pg_listening_channels()")) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isZero();
                }
            }
        }
    }

    @Test
    void aConnectionIsCheckedOnlyWhenItHasBeenSilentForAWhile() throws Exception {
        UnknownPool pool = new UnknownPool(ds);
        Duration silence = Duration.ofMillis(400);
        try (WakeUpBus _ = listening(pool.source, "silent", silence)) {
            long sent = System.nanoTime();
            notify("silent", "7:5");
            TestDb.await(() -> woken.contains("5"));
            int before = pool.checks.size();
            TestDb.await(() -> pool.checks.size() >= before + 2);
            assertThat(Duration.ofNanos(pool.checks.get(before) - sent)).isGreaterThanOrEqualTo(silence);
            assertThat(Duration.ofNanos(pool.checks.get(before + 1) - pool.checks.get(before))).isGreaterThanOrEqualTo(silence);
        }
    }

    @Test
    void aListenerThatWasDeafNoticesWhenItHears() throws Exception {
        UnknownPool pool = new UnknownPool(ds);
        pool.losesNotifications = true;
        try (WakeUpBus other = bus(pool.source, null, "deaf", Duration.ofMillis(100))) {
            TestDb.await(other::isDeaf);
            pool.losesNotifications = false;
            TestDb.await(other::isListening);
            assertThat(other.isDeaf()).isFalse();
        }
    }

    @Test
    void aListenerThatGetsNoConnectionTriesAgainNowAndThen() throws Exception {
        List<Long> tries = new CopyOnWriteArrayList<>();
        DataSource refuses = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, _) -> {
            if (method.getName().equals("isWrapperFor")) {
                return false;
            }
            tries.add(System.nanoTime());
            throw new SQLException("connection refused", "08001");
        });
        try (WakeUpBus _ = bus(refuses, null, "refused", Duration.ofMillis(100))) {
            TestDb.await(() -> tries.size() >= 3);
            assertThat(Duration.ofNanos(tries.get(2) - tries.get(0))).isGreaterThanOrEqualTo(Duration.ofSeconds(1));
        }
    }

    @Test
    void closingKeepsAnInterruptForTheCaller() throws Exception {
        WakeUpBus other = listening(new UnknownPool(ds).source, "interrupted");
        Thread.currentThread().interrupt();
        other.close();
        assertThat(Thread.interrupted()).isTrue();
    }

    /** A pool of a kind that Varde doesn't know, so that it listens on one of the pool's connections. */
    private static final class UnknownPool {
        final DataSource source;
        /** What the listener set the connection's autocommit to. */
        final List<Boolean> modes = new CopyOnWriteArrayList<>();
        /** When the listener asked if its connection still works, as nanoTime. */
        final List<Long> checks = new CopyOnWriteArrayList<>();
        volatile int listenerPid;
        volatile boolean losesNotifications;

        UnknownPool(DataSource pool) {
            this.source = (DataSource) proxy(DataSource.class, (method, args) -> method.getName().equals("isWrapperFor") ? false
                : connection((Connection) method.invoke(pool, args)));
        }

        private Connection connection(Connection conn) {
            if (!Thread.currentThread().getName().startsWith("varde-listen")) {
                return conn;
            }
            return (Connection) proxy(Connection.class, (method, args) -> {
                switch (method.getName()) {
                    case "setAutoCommit" -> modes.add((Boolean) args[0]);
                    case "isValid" -> checks.add(System.nanoTime());
                    case "unwrap" -> {
                        PGConnection pg = conn.unwrap(PGConnection.class);
                        listenerPid = pg.getBackendPID();
                        return proxy(PGConnection.class, (called, with) -> {
                            Object result = called.invoke(pg, with);
                            return losesNotifications && result instanceof PGNotification[] ? new PGNotification[0] : result;
                        });
                    }
                    default -> { }
                }
                return method.invoke(conn, args);
            });
        }

        @FunctionalInterface
        private interface Call {
            @Nullable Object on(Method method, Object[] args) throws Throwable;
        }

        private static Object proxy(Class<?> type, Call call) {
            return Proxy.newProxyInstance(UnknownPool.class.getClassLoader(), new Class<?>[] {type}, (_, method, args) -> call.on(method, args));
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDatabaseThatIsStartingUpDoesNotMoveTheListenerIntoThePool(boolean ownUrl) throws Exception {
        URI database = URI.create(ds.getJdbcUrl().substring("jdbc:".length()));
        try (SilentNetwork network = new SilentNetwork(database.getPort()); HikariDataSource through = new HikariDataSource()) {
            String url = "jdbc:postgresql://localhost:" + network.port() + database.getPath();
            through.setJdbcUrl(url);
            through.setUsername("postgres");
            network.startingUp(2);
            try (WakeUpBus other = bus(ownUrl ? ds : through, ownUrl ? url + "?user=postgres" : null, "late", Duration.ofMillis(100))) {
                TestDb.await(other::isListening);
                assertThat(network.refusalsLeft()).isZero();
                assertThat(other.usesDirectListenConnection()).isTrue();
            }
        }
    }

    @Test
    void aListenerWithAUrlOfItsOwnNeverUsesThePool() throws Exception {
        String url = ds.getJdbcUrl() + (ds.getJdbcUrl().contains("?") ? "&" : "?") + "user=nobody";
        try (WakeUpBus other = bus(ds, url, "refused", Duration.ofMillis(100))) {
            TestDb.await(other::isDeaf);
            assertThat(other.usesDirectListenConnection()).isTrue();
        }
    }

    @Test
    void behindATransactionPoolerItKnowsThatItHearsNothingUnlessItHasAnotherUrl() throws Exception {
        try (WakeUpBus deaf = bus(transactionPooler(), null, "pooler", Duration.ofMillis(100))) {
            TestDb.await(deaf::isDeaf);
            assertThat(deaf.isListening()).isFalse();
            assertThat(deaf.deaf()).extracting(WakeUpBus.Deaf::why).isEqualTo("No notifications arrive on the LISTEN connection");
        }
        String url = ds.getJdbcUrl() + (ds.getJdbcUrl().contains("?") ? "&" : "?") + "user=postgres";
        try (WakeUpBus hears = bus(transactionPooler(), url, "pooler", Duration.ofMillis(100))) {
            TestDb.await(hears::isListening);
            assertThat(hears.isDeaf()).isFalse();
            notify("pooler", "7:5");
            TestDb.await(() -> woken.contains("5"));
        }
    }

    /** Runs each statement on a connection that the client doesn't keep, as PgBouncer does. */
    private DataSource transactionPooler() {
        ClassLoader loader = getClass().getClassLoader();
        return (DataSource) Proxy.newProxyInstance(loader, new Class<?>[] {DataSource.class}, (_, method, args) -> {
            if (method.getName().equals("isWrapperFor")) {
                return false;
            }
            Connection client = (Connection) method.invoke(ds, args);
            return Proxy.newProxyInstance(loader, new Class<?>[] {Connection.class}, (_, called, callArgs) -> {
                if (!called.getName().equals("createStatement")) {
                    return called.invoke(client, callArgs);
                }
                return Proxy.newProxyInstance(loader, new Class<?>[] {Statement.class}, (_, onStatement, sql) -> {
                    if (onStatement.getName().equals("execute")) {
                        TestDb.query(ds, "SELECT 1");
                    }
                    return onStatement.getName().equals("execute") ? true : null;
                });
            });
        });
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
        WakeUpBus other = bus(dataSource, null, channel, check);
        TestDb.await(other::isListening);
        return other;
    }

    private WakeUpBus bus(DataSource dataSource, @Nullable String listenUrl, String channel, Duration check) {
        return new WakeUpBus(dataSource, listenUrl, channel, new Node(43), false, true, check, scheduler, (_, topic) -> woken.add("" + topic),
            () -> { });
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
