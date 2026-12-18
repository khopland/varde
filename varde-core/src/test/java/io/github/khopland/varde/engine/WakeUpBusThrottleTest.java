package io.github.khopland.varde.engine;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Leading-edge + trailing-coalesce throttling of {@link WakeUpBus#announceReady}: an idle node notifies at once, a
 * burst inside the coalesce window collapses into a leading and a single trailing {@code pg_notify}, concurrent
 * announcements racing the drain are never lost or duplicated, and {@code close()} stops pending flushes.
 */
class WakeUpBusThrottleTest {

    private static final long NODE = 42L;

    private ScheduledExecutorService scheduler;
    private final List<Notify> notifies = new CopyOnWriteArrayList<>();
    private final List<String> gatePayloads = new CopyOnWriteArrayList<>();
    private final AtomicInteger connections = new AtomicInteger();

    record Notify(long atNanos, List<Short> topics) {}

    @BeforeEach
    void setUp() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> Thread.ofPlatform().daemon(true).unstarted(r));
    }

    @AfterEach
    void tearDown() {
        scheduler.shutdownNow();
    }

    @Test
    void idleAnnouncementNotifiesOnTheLeadingEdge() throws Exception {
        // A long window: a trailing-only debounce would need 500 ms here
        try (WakeUpBus bus = bus(Duration.ofMillis(500))) {
            for (int round = 0; round < 3; round++) {
                notifies.clear();
                awaitIdle(Duration.ofMillis(500));
                long start = System.nanoTime();
                bus.announceReady((short) round);
                awaitNotifies(1, Duration.ofSeconds(2));
                long latencyMs = TimeUnit.NANOSECONDS.toMillis(notifies.getFirst().atNanos() - start);
                assertThat(latencyMs).as("leading-edge latency after idle").isLessThan(50);
                assertThat(notifies.getFirst().topics()).containsExactly((short) round);
            }
        }
    }

    @Test
    void burstWithinWindowCoalescesIntoLeadingAndSingleTrailingNotify() throws Exception {
        Duration window = Duration.ofMillis(300);
        try (WakeUpBus bus = bus(window)) {
            long start = System.nanoTime();
            for (short t = 0; t < 100; t++) {
                bus.announceReady(t);
            }
            assertThat(System.nanoTime() - start).as("burst fits in the window").isLessThan(window.toNanos());
            awaitQuiet(window.multipliedBy(2));

            assertThat(notifies).hasSizeBetween(1, 2);
            List<Short> all = new ArrayList<>();
            notifies.forEach(n -> all.addAll(n.topics()));
            assertThat(all).doesNotHaveDuplicates().hasSize(100);
            assertThat(new HashSet<>(all)).isEqualTo(range(100));
            if (notifies.size() == 2) {
                // The window opens when the leading flush *starts* (at or after `start`), not when its NOTIFY is
                // recorded, which also includes the connection checkout (slow on a cold JVM). Measure from `start`.
                long sinceBurst = notifies.get(1).atNanos() - start;
                assertThat(sinceBurst).as("trailing flush waits for the window").isGreaterThanOrEqualTo(window.toNanos());
            }
        }
    }

    @Test
    void repeatedTopicsInBurstAreSentOncePerFlush() throws Exception {
        try (WakeUpBus bus = bus(Duration.ofMillis(200))) {
            for (int i = 0; i < 1000; i++) {
                bus.announceReady((short) (i % 3));
            }
            awaitQuiet(Duration.ofMillis(400));
            assertThat(notifies).hasSizeBetween(1, 2);
            notifies.forEach(n -> assertThat(n.topics()).doesNotHaveDuplicates());
        }
    }

    @Test
    void concurrentAnnouncementsRacingTheDrainAreNeverLostOrDuplicated() throws Exception {
        int threads = 8;
        int perThread = 4000;
        try (WakeUpBus bus = bus(Duration.ofNanos(200_000))) {
            CountDownLatch go = new CountDownLatch(1);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int base = t * perThread;
                workers.add(Thread.ofPlatform().start(() -> {
                    try {
                        go.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < perThread; i++) {
                        bus.announceReady((short) (base + i));
                        if (i % 64 == 0) {
                            Thread.onSpinWait();
                        }
                    }
                }));
            }
            go.countDown();
            for (Thread w : workers) {
                w.join();
            }
            awaitQuiet(Duration.ofMillis(200));

            List<Short> all = new ArrayList<>();
            notifies.forEach(n -> all.addAll(n.topics()));
            assertThat(all).doesNotHaveDuplicates();
            assertThat(new HashSet<>(all)).isEqualTo(range(threads * perThread));
            assertThat(notifies.size()).as("throttled well below one NOTIFY per announcement").isLessThan(all.size());
        }
    }

    @Test
    void closeCancelsPendingTrailingFlushAndIgnoresLaterAnnouncements() throws Exception {
        AtomicInteger local = new AtomicInteger();
        WakeUpBus bus = new WakeUpBus(recordingDataSource(), NODE, true, false, scheduler,
            t -> local.incrementAndGet(), () -> { }, Duration.ofMillis(300));
        bus.announceReady((short) 1);
        awaitNotifies(1, Duration.ofSeconds(2));
        bus.announceReady((short) 2); // queued behind the window as a trailing flush
        bus.close();
        bus.announceReady((short) 3);
        Thread.sleep(500);

        assertThat(notifies).hasSize(1);
        assertThat(notifies.getFirst().topics()).containsExactly((short) 1);
        assertThat(local).as("local workers are still woken").hasValue(3);
        assertThat(connections).hasValue(1);
    }

    @Test
    void announceAfterSchedulerShutdownIsHarmless() {
        try (WakeUpBus bus = bus(Duration.ZERO)) {
            scheduler.shutdownNow();
            bus.announceReady((short) 1);
            bus.announceReady((short) 2);
        }
        assertThat(notifies).isEmpty();
    }

    // ---------------------------------------------------------------------------------------------

    private WakeUpBus bus(Duration window) {
        return new WakeUpBus(recordingDataSource(), NODE, true, false, scheduler, t -> { }, () -> { }, window);
    }

    private static Set<Short> range(int n) {
        Set<Short> s = new HashSet<>();
        for (int i = 0; i < n; i++) {
            s.add((short) i);
        }
        return s;
    }

    @Test
    void gateWakesGoOutAsTheirOwnPayloadNextToReadyTopics() throws Exception {
        List<Short> localReady = new CopyOnWriteArrayList<>();
        List<Short> localGate = new CopyOnWriteArrayList<>();
        try (WakeUpBus bus = new WakeUpBus(recordingDataSource(), NODE, true, false, scheduler, localReady::add,
            localGate::add, () -> { }, Duration.ofMillis(200), SqlSchema.DEFAULT.notifyChannel())) {
            bus.announceReady((short) 9); // leading edge: sent at once
            awaitNotifies(1, Duration.ofSeconds(2));
            bus.announceGateWake((short) 3);
            bus.announceGateWake((short) 4);
            bus.announceReady((short) 5);
            awaitQuiet(Duration.ofMillis(400));

            List<Short> ready = new ArrayList<>();
            notifies.forEach(n -> ready.addAll(n.topics()));
            assertThat(ready).containsExactly((short) 9, (short) 5);
            assertThat(gatePayloads).hasSize(1);
            assertThat(gatePayloads.getFirst()).isIn(NODE + ":g:3,4", NODE + ":g:4,3");
            assertThat(localReady).as("local workers woken at once").containsExactly((short) 9, (short) 5);
            assertThat(localGate).containsExactly((short) 3, (short) 4);
        }
    }

    @Test
    void receivedGatePayloadsWakeDeferredWorkersAndOwnEchoesAreIgnored() {
        List<Short> ready = new ArrayList<>();
        List<Short> gate = new ArrayList<>();
        WakeUpBus bus = new WakeUpBus(recordingDataSource(), NODE, true, false, scheduler, ready::add, gate::add,
            () -> { }, Duration.ofMillis(10), SqlSchema.DEFAULT.notifyChannel());

        bus.handlePayload("7:1,2");
        bus.handlePayload("7:g:3,4");
        bus.handlePayload(NODE + ":g:5");
        bus.handlePayload("7:g:x");

        assertThat(ready).containsExactly((short) 1, (short) 2);
        assertThat(gate).containsExactly((short) 3, (short) 4);
        bus.close();
    }

    private void awaitNotifies(int count, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (notifies.size() < count && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(notifies).hasSizeGreaterThanOrEqualTo(count);
    }

    /** Waits until no NOTIFY has been sent for {@code quiet}. */
    private void awaitQuiet(Duration quiet) throws InterruptedException {
        int seen = -1;
        while (seen != notifies.size()) {
            seen = notifies.size();
            Thread.sleep(quiet.toMillis());
        }
    }

    private void awaitIdle(Duration window) throws InterruptedException {
        Thread.sleep(window.toMillis() + 20);
    }

    /** A DataSource whose connections record every {@code pg_notify} payload with its send time. */
    private DataSource recordingDataSource() {
        return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "getConnection" -> {
                    connections.incrementAndGet();
                    yield connection();
                }
                case "hashCode" -> System.identityHashCode(proxy);
                case "equals" -> proxy == args[0];
                case "toString" -> "RecordingDataSource";
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private Connection connection() {
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "getAutoCommit" -> true;
                case "prepareStatement" -> statement();
                case "close" -> null;
                case "hashCode" -> System.identityHashCode(proxy);
                case "equals" -> proxy == args[0];
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private PreparedStatement statement() {
        String[] payload = new String[1];
        return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
            new Class<?>[] {PreparedStatement.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "setString" -> {
                    if ((int) args[0] == 2) {
                        payload[0] = (String) args[1];
                    }
                    yield null;
                }
                case "execute" -> {
                    if (payload[0].startsWith(NODE + ":" + WakeUpBus.GATE_MARKER)) {
                        gatePayloads.add(payload[0]);
                    } else {
                        notifies.add(parse(payload[0]));
                    }
                    yield true;
                }
                case "close" -> null;
                case "hashCode" -> System.identityHashCode(proxy);
                case "equals" -> proxy == args[0];
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Notify parse(String payload) {
        long now = System.nanoTime();
        int sep = payload.indexOf(':');
        assertThat(payload.substring(0, sep)).isEqualTo(Long.toString(NODE));
        List<Short> topics = new ArrayList<>();
        for (String part : payload.substring(sep + 1).split(",", -1)) {
            topics.add(Short.parseShort(part));
        }
        return new Notify(now, topics);
    }
}
