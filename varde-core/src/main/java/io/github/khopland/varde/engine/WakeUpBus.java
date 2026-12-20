package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Post-commit throttled {@code NOTIFY} publisher and {@code LISTEN} receiver.
 *
 * <p>Announcements are throttled with a leading edge and a trailing coalesce: the first announcement after a quiet
 * period is published right away (dispatched to the notify scheduler so the pushing thread never touches the pool),
 * and announcements arriving within {@link #DEFAULT_COALESCE_WINDOW} of the previous {@code NOTIFY} accumulate and go
 * out together in a single trailing {@code NOTIFY} when the window closes. Idle wake-ups therefore cost one
 * round-trip instead of a fixed debounce, while a busy node still sends at most one {@code NOTIFY} per window.
 *
 * <p>Never invokes {@code pg_notify} inside a user or completion transaction (avoiding Postgres's
 * global {@code PreCommit_Notify} lock), tags every payload with {@code originNodeId} so nodes
 * ignore their own echoes, and opens its long-lived {@code LISTEN} connection directly outside
 * HikariCP whenever pool coordinates are available so it neither consumes a pool slot nor triggers
 * pool leak detection.
 */
final class WakeUpBus implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WakeUpBus.class);
    private final String channel;

    /** Minimum spacing between two {@code NOTIFY}s from this node; announcements inside it coalesce. */
    static final Duration DEFAULT_COALESCE_WINDOW = Duration.ofMillis(10);

    /** Starts the topic list of a payload that also wakes workers a claim gate deferred. */
    static final String GATE_MARKER = "g:";

    private final DataSource dataSource;
    private final PoolInfo.@Nullable Direct directListen;
    private final long originNodeId;
    private final boolean notifyEnabled;
    private final boolean listenEnabled;
    private final Consumer<Integer> onTopicReady;
    private final Consumer<Integer> onGateWake;
    private final Runnable onListenEstablished;
    private final Set<Integer> pendingTopics = ConcurrentHashMap.newKeySet();
    private final Set<Integer> pendingGateTopics = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean flushScheduled = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ScheduledExecutorService scheduler;
    private final long coalesceWindowNanos;
    /** {@link System#nanoTime()} at which the last flush started; seeded so the first announcement is leading-edge. */
    private volatile long lastFlushNanos;
    private volatile @Nullable ScheduledFuture<?> pendingFlush;
    private volatile boolean listenFromPool;
    private volatile boolean listening;
    private volatile @Nullable Thread listenerThread;

    WakeUpBus(
        DataSource dataSource,
        long originNodeId,
        boolean notifyEnabled,
        boolean listenEnabled,
        ScheduledExecutorService scheduler,
        Consumer<Integer> onTopicReady,
        Runnable onListenEstablished
    ) {
        this(dataSource, originNodeId, notifyEnabled, listenEnabled, scheduler, onTopicReady, onListenEstablished,
            DEFAULT_COALESCE_WINDOW, SqlSchema.DEFAULT.notifyChannel());
    }

    WakeUpBus(
        DataSource dataSource,
        long originNodeId,
        boolean notifyEnabled,
        boolean listenEnabled,
        ScheduledExecutorService scheduler,
        Consumer<Integer> onTopicReady,
        Runnable onListenEstablished,
        Duration coalesceWindow
    ) {
        this(dataSource, originNodeId, notifyEnabled, listenEnabled, scheduler, onTopicReady, onListenEstablished,
            coalesceWindow, SqlSchema.DEFAULT.notifyChannel());
    }

    WakeUpBus(
        DataSource dataSource,
        long originNodeId,
        boolean notifyEnabled,
        boolean listenEnabled,
        ScheduledExecutorService scheduler,
        Consumer<Integer> onTopicReady,
        Runnable onListenEstablished,
        Duration coalesceWindow,
        String channel
    ) {
        this(dataSource, originNodeId, notifyEnabled, listenEnabled, scheduler, onTopicReady, onTopicReady,
            onListenEstablished, coalesceWindow, channel);
    }

    WakeUpBus(
        DataSource dataSource,
        long originNodeId,
        boolean notifyEnabled,
        boolean listenEnabled,
        ScheduledExecutorService scheduler,
        Consumer<Integer> onTopicReady,
        Consumer<Integer> onGateWake,
        Runnable onListenEstablished,
        Duration coalesceWindow,
        String channel
    ) {
        this.channel = channel;
        if (coalesceWindow.isNegative()) {
            throw new IllegalArgumentException("coalesceWindow must not be negative: " + coalesceWindow);
        }
        this.coalesceWindowNanos = coalesceWindow.toNanos();
        this.lastFlushNanos = System.nanoTime() - coalesceWindowNanos;
        this.dataSource = dataSource;
        this.directListen = listenEnabled ? PoolInfo.direct(dataSource).orElse(null) : null;
        this.listenFromPool = this.directListen == null;
        this.originNodeId = originNodeId;
        this.notifyEnabled = notifyEnabled;
        this.listenEnabled = listenEnabled;
        this.scheduler = scheduler;
        this.onTopicReady = onTopicReady;
        this.onGateWake = onGateWake;
        this.onListenEstablished = onListenEstablished;
        if (listenEnabled && this.directListen == null && !PoolInfo.unpooled(dataSource)) {
            log.info("LISTEN wake-up loop holds a connection from {}; size the pool accordingly",
                dataSource.getClass().getSimpleName());
        }
    }

    void start() {
        if (!listenEnabled) {
            return;
        }
        Thread t = Thread.ofVirtual().name("varde-listen-" + originNodeId).start(this::listenLoop);
        this.listenerThread = t;
    }

    /**
     * True while the {@code LISTEN} connection is up, so pushes and admin actions from other nodes reach this
     * node's workers without polling. Workers poll less often while this holds.
     */
    boolean isListening() {
        return listening;
    }

    /** True when the LISTEN loop is configured to bypass the connection pool. */
    boolean usesDirectListenConnection() {
        return listenEnabled && directListen != null && !listenFromPool;
    }

    /**
     * Wakes local workers immediately and schedules a post-commit {@code NOTIFY} for the topic: right away when no
     * {@code NOTIFY} went out within the coalesce window, otherwise once that window closes (coalesced with every
     * other topic announced meanwhile).
     */
    void announceReady(int topicId) {
        onTopicReady.accept(topicId);
        if (closed.get() || !notifyEnabled) {
            return;
        }
        pendingTopics.add(topicId);
        scheduleFlush();
    }

    /**
     * Like {@link #announceReady(int)}, but also wakes workers a claim gate deferred, here and on every other node:
     * for changes a gate must see at once, such as a new rate limit. Goes out as its own {@code NOTIFY} payload,
     * {@code <origin>:g:<topic ids>}, which older nodes cannot parse and ignore.
     */
    void announceGateWake(int topicId) {
        onGateWake.accept(topicId);
        if (closed.get() || !notifyEnabled) {
            return;
        }
        pendingGateTopics.add(topicId);
        scheduleFlush();
    }

    private void scheduleFlush() {
        if (flushScheduled.compareAndSet(false, true)) {
            long delay = Math.max(0L, lastFlushNanos + coalesceWindowNanos - System.nanoTime());
            try {
                pendingFlush = scheduler.schedule(this::flushPending, delay, TimeUnit.NANOSECONDS);
            } catch (RuntimeException ignored) {
                flushScheduled.set(false); // scheduler shut down: workers still poll
            }
        }
    }

    private void flushPending() {
        // Stamp before releasing the flag so whoever schedules the next flush measures its window from this one.
        // Releasing before draining means a topic added after the drain below always finds the flag free and
        // schedules another flush (a CAS that fails here saw the flag still set, so its add precedes the drain).
        lastFlushNanos = System.nanoTime();
        flushScheduled.set(false);
        if (closed.get() || (pendingTopics.isEmpty() && pendingGateTopics.isEmpty())) {
            return;
        }
        List<String> payloads = new ArrayList<>(2);
        drain(pendingTopics, originNodeId + ":", payloads);
        drain(pendingGateTopics, originNodeId + ":" + GATE_MARKER, payloads);
        if (payloads.isEmpty()) {
            return;
        }
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, ?)")) {
                for (String payload : payloads) {
                    ps.setString(1, channel);
                    ps.setString(2, payload);
                    ps.execute();
                }
            } finally {
                if (!prevAuto) {
                    try {
                        conn.setAutoCommit(false);
                    } catch (SQLException ignored) {
                        // Connection is closing; pool will discard if broken
                    }
                }
            }
        } catch (SQLException e) {
            log.debug("Post-commit wake-up NOTIFY failed (workers will still poll): {}", e.getMessage());
        }
    }

    /** PostgreSQL NOTIFY payloads are capped at 8,000 bytes; keep a comfortable margin below that limit. */
    private static final int MAX_NOTIFY_PAYLOAD_BYTES = 7_500;

    /** Removes the topics from {@code pending} and appends one or more chunked NOTIFY payloads under the 8 KB limit. */
    private static void drain(Set<Integer> pending, String prefix, List<String> out) {
        StringBuilder payload = new StringBuilder(prefix);
        boolean any = false;
        for (Integer topicId : List.copyOf(pending)) {
            if (!pending.remove(topicId)) {
                continue;
            }
            String token = topicId.toString();
            if (any && payload.length() + 1 + token.length() > MAX_NOTIFY_PAYLOAD_BYTES) {
                out.add(payload.toString());
                payload.setLength(0);
                payload.append(prefix);
                any = false;
            }
            if (any) {
                payload.append(',');
            }
            payload.append(token);
            any = true;
        }
        if (any) {
            out.add(payload.toString());
        }
    }

    private Connection openListenConnection() throws SQLException {
        PoolInfo.Direct target = directListen;
        if (!listenFromPool && target != null) {
            try {
                return DriverManager.getConnection(target.url(), target.properties());
            } catch (SQLException e) {
                if (e.getSQLState() != null && e.getSQLState().startsWith("08")) {
                    throw e; // transient connectivity error: keep trying direct on reconnect
                }
                listenFromPool = true;
                log.info("Could not open direct LISTEN connection outside the pool ({}); falling back to DataSource",
                    e.getMessage());
            }
        }
        return dataSource.getConnection();
    }

    private void listenLoop() {
        while (!closed.get()) {
            try (Connection conn = openListenConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                if (!prevAuto) {
                    conn.setAutoCommit(true);
                }
                try {
                    PGConnection pg = conn.unwrap(PGConnection.class);
                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("LISTEN " + channel);
                    }
                    boolean wasListening = false;
                    try {
                        listening = true;
                        wasListening = true;
                        // Anything announced while LISTEN was down was missed: let every local worker poll once
                        onListenEstablished.run();
                        while (!closed.get()) {
                            PGNotification[] notes = pg.getNotifications(100);
                            if (notes != null) {
                                for (PGNotification note : notes) {
                                    handlePayload(note.getParameter());
                                }
                            }
                        }
                    } finally {
                        listening = false;
                        if (wasListening && !closed.get()) {
                            // Wake idle pollers so they switch from listeningPollInterval back to pollInterval
                            onListenEstablished.run();
                        }
                    }
                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("UNLISTEN " + channel);
                    }
                } finally {
                    if (!prevAuto) {
                        try {
                            conn.setAutoCommit(false);
                        } catch (SQLException ignored) {
                            // Connection is closing; pool will discard if broken
                        }
                    }
                }
            } catch (SQLException | RuntimeException e) {
                if (!closed.get()) {
                    log.debug("LISTEN connection lost, reconnecting: {}", e.getMessage());
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
    }

    void handlePayload(String payload) {
        int sep = payload.indexOf(':');
        if (sep <= 0) {
            return;
        }
        try {
            long sender = Long.parseLong(payload.substring(0, sep));
            if (sender == originNodeId) {
                return; // ignore self-echo
            }
            String list = payload.substring(sep + 1);
            Consumer<Integer> target = onTopicReady;
            if (list.startsWith(GATE_MARKER)) {
                list = list.substring(GATE_MARKER.length());
                target = onGateWake;
            }
            for (String part : list.split(",", -1)) {
                if (!part.isBlank()) {
                    target.accept(Integer.parseInt(part.trim()));
                }
            }
        } catch (NumberFormatException ignored) {
            // ignore malformed notification
        }
    }

    @Override
    public void close() {
        closed.set(true);
        ScheduledFuture<?> f = pendingFlush;
        if (f != null) {
            f.cancel(false);
        }
        Thread t = this.listenerThread;
        if (t != null) {
            try {
                t.join(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (t.isAlive()) {
                t.interrupt();
            }
        }
    }
}
