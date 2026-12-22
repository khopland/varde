package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import static org.assertj.core.api.Assertions.assertThat;

/** What {@link WakeUpBus} sends to other nodes: everything announced in a window goes out once, together. */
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
        bus = new WakeUpBus(ds, "bus", 42, true, false, scheduler, (gate, topic) -> woken.add((gate ? "g" : "") + topic), () -> { });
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
