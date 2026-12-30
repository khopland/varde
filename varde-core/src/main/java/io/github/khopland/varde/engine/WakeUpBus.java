package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.ObjIntConsumer;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tells workers, here at once and on other nodes through NOTIFY, that a topic has work. A NOTIFY carries the sender's
 * node id and topic ids, {@code 12:3,4,g7}; a {@code g} also ends the wait of a worker that a claim gate holds back. With
 * {@code d1767112000000}, a node that does no housekeeping says when a task that it pushed is due, in milliseconds.
 */
final class WakeUpBus implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WakeUpBus.class);
    static final Duration COALESCE_WINDOW = Duration.ofMillis(10);
    private static final int MAX_PAYLOAD = 7_500;
    /** How long the listener waits at a time. A notification ends the wait, and so does {@link #close} by an interrupt. */
    static final Duration LISTEN_WAIT = Duration.ofSeconds(5);
    /** A connection that has been silent for this long is checked, because a network can drop it without telling us. */
    static final Duration LISTEN_CHECK = Duration.ofSeconds(30);
    /** What a node sends itself to find out whether it hears anything. Others ignore it. */
    private static final String ECHO = "e";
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
    private final Consumer<Instant> due;
    private final Runnable onListening;
    private final Set<String> pending = ConcurrentHashMap.newKeySet();
    /** The first of the times to tell of, in milliseconds. Whoever looks then sees the later ones too. */
    private final AtomicLong firstDue = new AtomicLong(Long.MAX_VALUE);
    private final AtomicBoolean flushScheduled = new AtomicBoolean();
    private final ReentrantLock flushing = new ReentrantLock();
    private final PoolInfo.@Nullable Direct direct;
    /** Whether that is not where the pool connects to. */
    private final boolean ownUrl;
    private volatile long lastFlush = System.nanoTime() - COALESCE_WINDOW.toNanos();
    private volatile boolean closed;
    private volatile boolean listenFromPool;
    private volatile boolean listening;
    private volatile @Nullable Deaf deaf;
    private volatile @Nullable Thread listener;

    /** @param listenUrl where to listen if it is not where {@code dataSource} connects to, which may be a pooler */
    WakeUpBus(
        DataSource dataSource, @Nullable String listenUrl, String channel, long nodeId, boolean notifies, boolean listens, Duration listenCheck,
        ScheduledExecutorService scheduler, ObjIntConsumer<Boolean> wake, Consumer<Instant> due,
        Runnable onListening
    ) {
        this.dataSource = dataSource;
        this.channel = channel;
        this.nodeId = nodeId;
        this.notifies = notifies;
        this.listenCheck = listenCheck;
        this.scheduler = scheduler;
        this.wake = wake;
        this.due = due;
        this.onListening = onListening;
        PoolInfo.Direct pool = listens ? PoolInfo.direct(dataSource).orElse(null) : null;
        this.direct = !listens || listenUrl == null ? pool
            : new PoolInfo.Direct(listenUrl, pool == null ? new Properties() : pool.properties());
        this.ownUrl = listens && listenUrl != null;
        this.listenFromPool = direct == null;
        if (listens) {
            if (direct == null && !PoolInfo.unpooled(dataSource)) {
                log.info("LISTEN holds a connection from {}; size the pool accordingly", dataSource.getClass().getSimpleName());
            }
            this.listener = Thread.ofVirtual().name("varde-listen-" + nodeId).start(this::listenLoop);
        }
    }

    /** Whether notifications arrive, which is known from the first one: the node's own. */
    boolean isListening() {
        return listening;
    }

    /** Whether nothing arrives where it listens, or it can't connect to its own URL. */
    boolean isDeaf() {
        return deaf != null;
    }

    /** Why nothing arrives, and what to do about it. */
    record Deaf(String why, String advice) {}

    @Nullable Deaf deaf() {
        return deaf;
    }

    /** Whether it has a connection that listens; a producer-only node has none. */
    boolean listens() {
        return listener != null;
    }

    boolean usesDirectListenConnection() {
        return !listenFromPool;
    }

    void announce(int topicId, boolean gate) {
        wake.accept(gate, topicId);
        if (notifies) {
            pending.add(gate ? "g" + topicId : Integer.toString(topicId));
            scheduleFlush();
        }
    }

    void announceDue(Instant runAt) {
        if (notifies) {
            firstDue.accumulateAndGet(runAt.toEpochMilli(), Math::min);
            scheduleFlush();
        }
    }

    private boolean isSilent() {
        return pending.isEmpty() && firstDue.get() == Long.MAX_VALUE;
    }

    /** One flush at a time: what comes while it waits for the database shares the next one. */
    private void scheduleFlush() {
        if (!closed && !isSilent() && flushScheduled.compareAndSet(false, true)) {
            long delay = Math.max(0L, lastFlush + COALESCE_WINDOW.toNanos() - System.nanoTime());
            try {
                var _ = scheduler.schedule(this::flush, delay, TimeUnit.NANOSECONDS);
            } catch (RuntimeException e) {
                flushScheduled.set(false); // shutting down; other nodes still poll
            }
        }
    }

    private void flush() {
        flushing.lock();
        try {
            lastFlush = System.nanoTime();
            send(dataSource);
        } finally {
            flushing.unlock();
            flushScheduled.set(false);
        }
        scheduleFlush();
    }

    /**
     * Sends what is left after {@link #close}, such as what the node gave back as it stopped: the flush for it was cut short,
     * or never ran.
     */
    void flushLast(DataSource from) {
        boolean mine = false;
        try {
            mine = flushing.tryLock(1, TimeUnit.SECONDS);
            pending.remove(ECHO);
            if (mine && !isSilent()) {
                send(from);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (mine) {
                flushing.unlock();
            }
        }
    }

    private void send(DataSource from) {
        long dueMillis = firstDue.getAndSet(Long.MAX_VALUE);
        if (dueMillis != Long.MAX_VALUE) {
            pending.add("d" + dueMillis);
        }
        List<String> tokens = List.copyOf(pending);
        List<String> payloads = new ArrayList<>();
        StringBuilder payload = new StringBuilder();
        for (String token : tokens) {
            pending.remove(token);
            if (payload.length() + token.length() > MAX_PAYLOAD) {
                payloads.add(payload.toString());
                payload.setLength(0);
            }
            payload.append(payload.isEmpty() ? nodeId + ":" : ",").append(token);
        }
        payloads.add(payload.toString());
        try {
            EngineTx.<@Nullable Void>run(from::getConnection, true, new EngineTx.Attempt(), conn -> {
                try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, p) FROM unnest(?::text[]) p WHERE p <> ''")) {
                    ps.setString(1, channel);
                    ps.setArray(2, conn.createArrayOf("text", payloads.toArray()));
                    ps.execute();
                }
                return null;
            });
        } catch (RuntimeException e) {
            log.debug("NOTIFY failed, other nodes still poll: {}", e.getMessage());
            if (closed) {
                pending.addAll(tokens); // for flushLast
            }
        }
    }

    private Connection connect() throws SQLException {
        PoolInfo.Direct target = direct;
        if (target == null || listenFromPool) {
            return dataSource.getConnection();
        }
        try {
            return DriverManager.getConnection(target.url(), target.properties());
        } catch (SQLException e) {
            if (ownUrl) {
                warnDeaf(new Deaf("Can't connect to listenUrl (varde.listen-url in Spring): " + e.getMessage(),
                    "Check the URL, and that this node can reach Postgres there"));
                throw e; // the pool is no way out: it is a pooler that made someone set the URL
            }
            if (TransientSql.isTransient(e)) {
                throw e; // Postgres can't be reached or is starting up; try again later
            }
            listenFromPool = true;
            log.info("Could not open a LISTEN connection outside the pool ({}); using the pool", e.getMessage());
            return dataSource.getConnection();
        }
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
                        echo();
                        long heard = System.nanoTime();
                        while (!closed) {
                            PGNotification[] notes = pg.getNotifications(waitMs);
                            if (notes.length > 0 && !listening) {
                                listening = true;
                                deaf = null;
                                onListening.run();
                            }
                            for (PGNotification note : notes) {
                                receive(note.getParameter());
                            }
                            boolean check = notes.length == 0 && System.nanoTime() - heard >= listenCheck.toNanos();
                            if (check && !conn.isValid(Math.toIntExact(LISTEN_WAIT.toSeconds()))) {
                                throw new SQLException("the database does not answer on it");
                            }
                            if (check && !listening) {
                                // A pooler that gives each transaction another connection lets LISTEN through, but not what comes of it
                                warnDeaf(new Deaf("No notifications arrive on the LISTEN connection", "If PgBouncer or another pooler in"
                                    + " transaction mode is in between, set listenUrl (varde.listen-url in Spring) to the JDBC URL of"
                                    + " Postgres itself"));
                                echo();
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
                if (!closed) {
                    log.debug("LISTEN connection lost, reconnecting: {}", t.toString());
                    EngineSupport.sleepQuietly(500);
                }
            }
        }
    }

    private void echo() {
        pending.add(ECHO);
        scheduleFlush();
    }

    private void warnDeaf(Deaf why) {
        if (deaf == null) {
            deaf = why;
            log.warn("Until node {} hears from other nodes, it finds the tasks that they push by polling, every pollInterval. {}. {}",
                nodeId, why.why, why.advice);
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
                if (token.startsWith("d")) {
                    due.accept(Instant.ofEpochMilli(Long.parseLong(token.substring(1))));
                    continue;
                }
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
