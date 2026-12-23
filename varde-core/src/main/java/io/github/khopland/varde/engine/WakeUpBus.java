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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.ObjIntConsumer;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tells workers, here at once and on other nodes through NOTIFY, that a topic has work. A NOTIFY carries the sender's
 * node id and topic ids, {@code 12:3,4,g7}; a {@code g} also ends the wait of a worker that a claim gate holds back.
 */
final class WakeUpBus implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WakeUpBus.class);
    static final Duration COALESCE_WINDOW = Duration.ofMillis(10);
    private static final int MAX_PAYLOAD = 7_500;
    /** How long the listener waits at a time. A notification ends the wait, and so does {@link #close} by an interrupt. */
    static final Duration LISTEN_WAIT = Duration.ofSeconds(5);
    /** A connection that has been silent for this long is checked, because a network can drop it without telling us. */
    static final Duration LISTEN_CHECK = Duration.ofSeconds(30);
    /** {@link #LISTEN_WAIT} on a connection from the pool, which an interrupt would break for whoever gets it next. */
    private static final Duration POOLED_LISTEN_WAIT = Duration.ofMillis(100);

    private final DataSource dataSource;
    private final String channel;
    private final long nodeId;
    private final boolean notifies;
    private final Duration listenCheck;
    private final ScheduledExecutorService scheduler;
    /** Takes whether the wake-up is also for gated workers, and the topic. */
    private final ObjIntConsumer<Boolean> wake;
    private final Runnable onListening;
    private final Set<String> pending = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean flushScheduled = new AtomicBoolean();
    private final PoolInfo.@Nullable Direct direct;
    private volatile long lastFlush = System.nanoTime() - COALESCE_WINDOW.toNanos();
    private volatile boolean closed;
    private volatile boolean listenFromPool;
    private volatile boolean listening;
    private volatile @Nullable Thread listener;

    WakeUpBus(
        DataSource dataSource, String channel, long nodeId, boolean notifies, boolean listens, Duration listenCheck,
        ScheduledExecutorService scheduler, ObjIntConsumer<Boolean> wake, Runnable onListening
    ) {
        this.dataSource = dataSource;
        this.channel = channel;
        this.nodeId = nodeId;
        this.notifies = notifies;
        this.listenCheck = listenCheck;
        this.scheduler = scheduler;
        this.wake = wake;
        this.onListening = onListening;
        this.direct = listens ? PoolInfo.direct(dataSource).orElse(null) : null;
        this.listenFromPool = direct == null;
        if (listens) {
            if (direct == null && !PoolInfo.unpooled(dataSource)) {
                log.info("LISTEN holds a connection from {}; size the pool accordingly", dataSource.getClass().getSimpleName());
            }
            this.listener = Thread.ofVirtual().name("varde-listen-" + nodeId).start(this::listenLoop);
        }
    }

    boolean isListening() {
        return listening;
    }

    boolean usesDirectListenConnection() {
        return !listenFromPool;
    }

    void announce(int topicId, boolean gate) {
        wake.accept(gate, topicId);
        if (closed || !notifies) {
            return;
        }
        pending.add(gate ? "g" + topicId : Integer.toString(topicId));
        scheduleFlush();
    }

    /** One flush at a time: what comes while it waits for the database shares the next one. */
    private void scheduleFlush() {
        if (!pending.isEmpty() && flushScheduled.compareAndSet(false, true)) {
            long delay = Math.max(0L, lastFlush + COALESCE_WINDOW.toNanos() - System.nanoTime());
            try {
                var _ = scheduler.schedule(this::flush, delay, TimeUnit.NANOSECONDS);
            } catch (RuntimeException e) {
                flushScheduled.set(false); // shutting down; other nodes still poll
            }
        }
    }

    private void flush() {
        lastFlush = System.nanoTime();
        List<String> payloads = new ArrayList<>();
        StringBuilder payload = new StringBuilder();
        for (String token : List.copyOf(pending)) {
            pending.remove(token);
            if (payload.length() + token.length() > MAX_PAYLOAD) {
                payloads.add(payload.toString());
                payload.setLength(0);
            }
            payload.append(payload.isEmpty() ? nodeId + ":" : ",").append(token);
        }
        payloads.add(payload.toString());
        try {
            EngineTx.<@Nullable Void>run(dataSource, true, new EngineTx.Attempt(), conn -> {
                try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, p) FROM unnest(?::text[]) p WHERE p <> ''")) {
                    ps.setString(1, channel);
                    ps.setArray(2, conn.createArrayOf("text", payloads.toArray()));
                    ps.execute();
                }
                return null;
            });
        } catch (RuntimeException e) {
            log.debug("NOTIFY failed, other nodes still poll: {}", e.getMessage());
        } finally {
            flushScheduled.set(false);
        }
        scheduleFlush();
    }

    private Connection connect() throws SQLException {
        PoolInfo.Direct target = direct;
        if (target != null && !listenFromPool) {
            try {
                return DriverManager.getConnection(target.url(), target.properties());
            } catch (SQLException e) {
                if (e.getSQLState() != null && e.getSQLState().startsWith("08")) {
                    throw e; // the server cannot be reached now; try again later
                }
                listenFromPool = true;
                log.info("Could not open a LISTEN connection outside the pool ({}); using the pool", e.getMessage());
            }
        }
        return dataSource.getConnection();
    }

    private void listenLoop() {
        while (!closed) {
            try (Connection conn = connect()) {
                int waitMs = Math.toIntExact((listenFromPool ? POOLED_LISTEN_WAIT : LISTEN_WAIT).toMillis());
                boolean before = conn.getAutoCommit();
                conn.setAutoCommit(true);
                try (Statement st = conn.createStatement()) {
                    PGConnection pg = conn.unwrap(PGConnection.class);
                    st.execute("LISTEN " + channel);
                    try {
                        listening = true;
                        onListening.run();
                        long heard = System.nanoTime();
                        while (!closed) {
                            PGNotification[] notes = pg.getNotifications(waitMs);
                            for (PGNotification note : notes) {
                                receive(note.getParameter());
                            }
                            boolean check = notes.length == 0 && System.nanoTime() - heard >= listenCheck.toNanos();
                            if (check && !conn.isValid(Math.toIntExact(LISTEN_WAIT.toSeconds()))) {
                                throw new SQLException("the database does not answer on it");
                            }
                            if (check || notes.length > 0) {
                                heard = System.nanoTime();
                            }
                        }
                    } finally {
                        listening = false;
                        onListening.run(); // workers poll at their shorter interval again
                    }
                    st.execute("UNLISTEN " + channel);
                } finally {
                    if (!before && !conn.isClosed()) {
                        conn.setAutoCommit(false);
                    }
                }
            } catch (Throwable t) {
                EngineSupport.rethrowFatal(t);
                if (!closed) {
                    log.debug("LISTEN connection lost, reconnecting: {}", t.toString());
                    EngineSupport.sleepQuietly(500);
                }
            }
        }
    }

    void receive(String payload) {
        int colon = payload.indexOf(':');
        if (colon <= 0 || payload.substring(0, colon).equals(Long.toString(nodeId))) {
            return;
        }
        for (String token : payload.substring(colon + 1).split(",", -1)) {
            boolean gate = token.startsWith("g");
            try {
                wake.accept(gate, Integer.parseInt(gate ? token.substring(1) : token));
            } catch (NumberFormatException ignored) {
                // not from this version of Varde
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        Thread thread = listener;
        if (thread != null) {
            if (!listenFromPool) {
                thread.interrupt();
            }
            try {
                thread.join(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            thread.interrupt();
        }
    }
}
