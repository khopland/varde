package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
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
 *
 * <p>If every node looked for the same few tasks, all but one would do so in vain. So {@code 12>34:3,4} is for node 34 alone. It
 * tells the others if it has no room, and they look a little later in case it is gone. A node of an older version takes that for
 * an ordinary one.
 */
final class WakeUpBus implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WakeUpBus.class);
    static final Duration COALESCE_WINDOW = Duration.ofMillis(10);
    private static final int MAX_PAYLOAD = 7_500;
    /** So many topics fit in one payload, whatever their ids. All nodes are told of the others. */
    private static final int MOST_FOR_SOME = 500;
    /** How long the listener waits at a time. A notification ends the wait, and so does {@link #close} by an interrupt. */
    static final Duration LISTEN_WAIT = Duration.ofSeconds(5);
    /** A connection that has been silent for this long is checked, because a network can drop it without telling us. */
    static final Duration LISTEN_CHECK = Duration.ofSeconds(30);
    /** What a node sends itself to find out whether it hears anything. Others ignore it. */
    private static final String ECHO = "e";
    /** {@link #LISTEN_WAIT} on a connection from the pool, which an interrupt would break for whoever gets it next. */
    private static final Duration POOLED_LISTEN_WAIT = Duration.ofMillis(100);

    /** The node that this belongs to, and what it hears besides that every node is to look for work. */
    interface Node {
        /** This node's id, which changes when it loses its lease. */
        long id();

        /** A topic has work, and only this node was told. */
        void wakeAlone(int topicId);

        /** A topic has work, and another node was told. */
        void toldAnother(int topicId);

        /** A task is due then, which the node that pushed it does not see to. */
        void due(Instant runAt);

        /** Notifies as many of the nodes that run each topic as {@code nodes} says. */
        void tellSome(Connection conn, List<Some> topics, List<Integer> nodes) throws SQLException;
    }

    /** Some of the nodes that run a topic, and whether this one, which knows already, is not to be among them. */
    record Some(int topicId, boolean others) {}

    private final DataSource dataSource;
    private final String channel;
    private final boolean notifies;
    private final Duration listenCheck;
    private final ScheduledExecutorService scheduler;
    /** Takes whether the wake-up is also for gated workers, and the topic. */
    private final ObjIntConsumer<Boolean> wake;
    private final Node node;
    private final Runnable onListening;
    private final Set<String> pending = ConcurrentHashMap.newKeySet();
    /** How many nodes to tell of a topic, if not all. */
    private final Map<Some, Integer> pendingForSome = new ConcurrentHashMap<>();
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
        DataSource dataSource, @Nullable String listenUrl, String channel, Node node, boolean notifies, boolean listens, Duration listenCheck,
        ScheduledExecutorService scheduler, ObjIntConsumer<Boolean> wake, Runnable onListening
    ) {
        this.dataSource = dataSource;
        this.channel = channel;
        this.node = node;
        this.notifies = notifies;
        this.listenCheck = listenCheck;
        this.scheduler = scheduler;
        this.wake = wake;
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
            this.listener = Thread.ofVirtual().name("varde-listen-" + node.id()).start(this::listenLoop);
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
        tellAll(topicId, gate);
    }

    /** Tells every other node. */
    void tellAll(int topicId, boolean gate) {
        if (notifies) {
            pending.add(gate ? "g" + topicId : Integer.toString(topicId));
            scheduleFlush();
        }
    }

    /** Tells so many of the nodes that run the topic. */
    void tellSome(Some some, int nodes) {
        if (notifies) {
            pendingForSome.merge(some, nodes, Integer::sum);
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
        return pending.isEmpty() && pendingForSome.isEmpty() && firstDue.get() == Long.MAX_VALUE;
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
        Map<Some, Integer> forSome = new HashMap<>();
        for (Some some : List.copyOf(pendingForSome.keySet())) {
            Integer nodes = pendingForSome.remove(some);
            if (nodes == null || pending.contains(Integer.toString(some.topicId))) {
                continue;
            }
            if (forSome.size() < MOST_FOR_SOME) {
                forSome.put(some, nodes);
            } else {
                pending.add(Integer.toString(some.topicId));
            }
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
            payload.append(payload.isEmpty() ? node.id() + ":" : ",").append(token);
        }
        payloads.add(payload.toString());
        try {
            EngineTx.<@Nullable Void>run(from::getConnection, true, new EngineTx.Attempt(), conn -> {
                if (!tokens.isEmpty()) {
                    try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify(?, p) FROM unnest(?::text[]) p WHERE p <> ''")) {
                        ps.setString(1, channel);
                        ps.setArray(2, conn.createArrayOf("text", payloads.toArray()));
                        ps.execute();
                    }
                }
                if (!forSome.isEmpty()) {
                    List<Some> topics = List.copyOf(forSome.keySet());
                    node.tellSome(conn, topics, topics.stream().map(forSome::get).toList());
                }
                return null;
            });
        } catch (RuntimeException e) {
            log.debug("NOTIFY failed, other nodes still poll: {}", e.getMessage());
            forSome.keySet().forEach(some -> wake.accept(false, some.topicId)); // it may have been for this node
            if (closed) { // for flushLast
                pending.addAll(tokens);
                forSome.keySet().forEach(some -> pending.add(Integer.toString(some.topicId)));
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
                node.id(), why.why, why.advice);
        }
    }

    void receive(String payload) {
        int colon = payload.indexOf(':');
        String self = Long.toString(node.id());
        String[] names = payload.substring(0, Math.max(0, colon)).split(">", 2);
        if (colon <= 0 || (names.length == 1 && names[0].equals(self))) {
            return;
        }
        for (String token : payload.substring(colon + 1).split(",", -1)) {
            boolean gate = token.startsWith("g");
            try {
                if (token.startsWith("d")) {
                    node.due(Instant.ofEpochMilli(Long.parseLong(token.substring(1))));
                } else if (names.length == 2 && names[1].equals(self)) {
                    node.wakeAlone(Integer.parseInt(token));
                } else if (names.length == 2) {
                    node.toldAnother(Integer.parseInt(token));
                } else {
                    wake.accept(gate, Integer.parseInt(gate ? token.substring(1) : token));
                }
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
