package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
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
 * Post-commit debounced {@code NOTIFY} publisher and {@code LISTEN} receiver.
 *
 * <p>Never invokes {@code pg_notify} inside a user or completion transaction (avoiding Postgres's
 * global {@code PreCommit_Notify} lock), tags every payload with {@code originNodeId} so nodes
 * ignore their own echoes, and opens its long-lived {@code LISTEN} connection directly outside
 * HikariCP whenever pool coordinates are available so it neither consumes a pool slot nor triggers
 * pool leak detection.
 */
final class WakeUpBus implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WakeUpBus.class);
    private static final String CHANNEL = "varde_ready";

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

    /** Schedules a post-commit debounced NOTIFY for the given topic (and wakes local workers immediately). */
    void announceReady(short topicId) {
        onTopicReady.accept(topicId);
        if (closed.get() || !notifyEnabled) {
            return;
        }
        pendingTopics.add(topicId);
        if (flushScheduled.compareAndSet(false, true)) {
            try {
                var _ = scheduler.schedule(this::flushPending, 15, TimeUnit.MILLISECONDS);
            } catch (RuntimeException ignored) {
                flushScheduled.set(false);
            }
        }
    }

    private void flushPending() {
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
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, ?)")) {
            if (!conn.getAutoCommit()) {
                conn.setAutoCommit(true);
            }
            ps.setString(1, CHANNEL);
            ps.setString(2, payload.toString());
            ps.execute();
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
                if (!conn.getAutoCommit()) {
                    conn.setAutoCommit(true);
                }
                PGConnection pg = conn.unwrap(PGConnection.class);
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("LISTEN " + CHANNEL);
                }
                try {
                    listening = true;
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
                }
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("UNLISTEN " + CHANNEL);
                }
            } catch (SQLException e) {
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
