package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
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
    private final @Nullable String familyChannel;
    private final @Nullable Consumer<String> onFamilyPayload;

    /** Minimum spacing between two {@code NOTIFY}s from this node; announcements inside it coalesce. */
    static final Duration DEFAULT_COALESCE_WINDOW = Duration.ofMillis(10);

    private final DataSource dataSource;
    private final PoolInfo.@Nullable Direct directListen;
    private final long originNodeId;
    private final boolean notifyEnabled;
    private final boolean listenEnabled;
    private final Consumer<Short> onTopicReady;
    private final Runnable onListenEstablished;
    private final Set<Short> pendingTopics = ConcurrentHashMap.newKeySet();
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
        Consumer<Short> onTopicReady,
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
        Consumer<Short> onTopicReady,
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
        Consumer<Short> onTopicReady,
        Runnable onListenEstablished,
        Duration coalesceWindow,
        String channel
    ) {
        this(dataSource, originNodeId, notifyEnabled, listenEnabled, scheduler, onTopicReady, onListenEstablished,
            coalesceWindow, channel, null, null);
    }

    WakeUpBus(
        DataSource dataSource,
        long originNodeId,
        boolean notifyEnabled,
        boolean listenEnabled,
        ScheduledExecutorService scheduler,
        Consumer<Short> onTopicReady,
        Runnable onListenEstablished,
        Duration coalesceWindow,
        String channel,
        @Nullable String familyChannel,
        @Nullable Consumer<String> onFamilyPayload
    ) {
        this.channel = channel;
        this.familyChannel = familyChannel;
        this.onFamilyPayload = onFamilyPayload;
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
    void announceReady(short topicId) {
        onTopicReady.accept(topicId);
        if (closed.get() || !notifyEnabled) {
            return;
        }
        pendingTopics.add(topicId);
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
        if (closed.get() || pendingTopics.isEmpty()) {
            return;
        }
        StringBuilder payload = new StringBuilder();
        payload.append(originNodeId).append(':');
        boolean any = false;
        for (Short topicId : List.copyOf(pendingTopics)) {
            if (pendingTopics.remove(topicId)) {
                if (any) {
                    payload.append(',');
                }
                payload.append(topicId);
                any = true;
            }
        }
        if (!any) {
            return;
        }
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, ?)")) {
                ps.setString(1, channel);
                ps.setString(2, payload.toString());
                ps.execute();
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
                        if (familyChannel != null) {
                            stmt.execute("LISTEN " + familyChannel);
                        }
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
                                    if (familyChannel != null && familyChannel.equals(note.getName())) {
                                        Consumer<String> handler = onFamilyPayload;
                                        if (handler != null) {
                                            handler.accept(note.getParameter());
                                        }
                                    } else {
                                        handlePayload(note.getParameter());
                                    }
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
                        if (familyChannel != null) {
                            stmt.execute("UNLISTEN " + familyChannel);
                        }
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

    private void handlePayload(String payload) {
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
            for (String part : list.split(",", -1)) {
                if (!part.isBlank()) {
                    onTopicReady.accept(Short.parseShort(part.trim()));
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
