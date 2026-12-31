package io.github.khopland.varde.ratelimit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.extension.ClaimGate.ClaimPermit;
import io.github.khopland.varde.extension.ExtensionContext;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Token buckets in {@code varde.rate_limit_bucket}, shared by every node: a row per bucket, and a statement per call that
 * commits by itself. An error keeps the claim back rather than letting it through without a limit.
 *
 * <p>A node asks for a bucket from one worker at a time. They would only wait for the row in Postgres, each with a
 * connection of its own, and once one of them finds the bucket empty the others know how long to wait without asking.
 */
final class PostgresBuckets {

    /** Another node may give back tokens, or go away with them, so a worker looks again at least this often. */
    static final Duration RECHECK = Duration.ofSeconds(5);
    private static final Duration AFTER_ERROR = Duration.ofSeconds(1);

    static final String SEED = load("rate_limit_seed");
    static final String TAKE = load("rate_limit_take");
    static final String REFUND = load("rate_limit_refund");
    static final String PEEK = load("rate_limit_peek");

    private static final Logger log = LoggerFactory.getLogger(PostgresBuckets.class);

    private final String name;
    private final ExtensionContext context;
    private final DataSource dataSource;
    private final Function<String, Rate> rates;
    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();
    private volatile boolean failing;

    PostgresBuckets(String name, ExtensionContext context, Function<String, Rate> rates) {
        this.name = name;
        this.context = context;
        this.dataSource = context.dataSource();
        this.rates = rates;
    }

    /** Takes up to {@code maxTasks} tokens for a claim on {@code topic}, or tells how long to wait for some. */
    ClaimPermit take(String key, String topic, int maxTasks) {
        return buckets.computeIfAbsent(key, Bucket::new).take(topic, maxTasks);
    }

    /**
     * Puts back the tokens that a claim did not use, and returns the topics with workers to wake: those sleep until the next
     * token is due, which may be long after these came back. A topic that {@code claimedNothing} has no work for its other
     * workers either, so it is left out: waking it would only start the same empty claim again.
     */
    Set<String> refund(String key, String topic, int unused, boolean claimedNothing) {
        return buckets.computeIfAbsent(key, Bucket::new).refund(topic, unused, claimedNothing);
    }

    /** Whole tokens available now. */
    int available(String key) {
        Rate rate = rates.apply(key);
        Instant now = context.clock().instant();
        Double tokens = run("read", key, conn -> {
            try (PreparedStatement ps = prepare(conn, PEEK, key, rate); ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getDouble(1) : rate.burst();
            }
        });
        if (tokens == null) {
            return 0;
        }
        Bucket bucket = buckets.get(key);
        if (bucket != null) {
            bucket.recordSeen(tokens, now);
        }
        return (int) (double) tokens;
    }

    /** Whether the last database operation against {@code varde.rate_limit_bucket} failed. */
    boolean isFailing() {
        return failing;
    }

    /**
     * Last observed token count for {@code key}, projected forward by the local clock without hitting Postgres,
     * or {@code null} when Postgres is unreachable or no snapshot has been observed yet.
     * Used by health diagnostics so health checks never block on database connections.
     */
    @Nullable Integer estimatedAvailable(String key) {
        if (failing) {
            return null;
        }
        Rate rate = rates.apply(key);
        Bucket bucket = buckets.get(key);
        return bucket != null ? bucket.estimatedAvailable(rate) : null;
    }

    /** The keys this node has used, sorted. */
    List<String> keys() {
        return buckets.keySet().stream().sorted().toList();
    }

    /** Fills the buckets up to now, before the rate changes. */
    void fill() {
        buckets.forEach((key, bucket) -> bucket.refund("", 0, false));
    }

    private record Snapshot(double tokens, Instant at) {}

    private final class Bucket {
        private final String key;
        private final ReentrantLock lock = new ReentrantLock();
        // Guarded by lock
        private final Set<String> waiting = new HashSet<>();
        private @Nullable Instant emptyUntil;
        private volatile @Nullable Snapshot lastSeen;

        Bucket(String key) {
            this.key = key;
        }

        void recordSeen(double tokens, Instant at) {
            lastSeen = new Snapshot(tokens, at);
        }

        @Nullable Integer estimatedAvailable(Rate rate) {
            Snapshot snap = lastSeen;
            if (snap == null) {
                return null;
            }
            double elapsedSeconds = Math.max(0.0,
                Duration.between(snap.at, context.clock().instant()).toNanos() / 1_000_000_000.0);
            double projected = Math.min(rate.burst(), snap.tokens + elapsedSeconds * rate.perSecond());
            return (int) Math.floor(Math.max(0.0, projected));
        }

        ClaimPermit take(String topic, int maxTasks) {
            lock.lock();
            try {
                Instant now = context.clock().instant();
                Duration left = emptyUntil != null ? Duration.between(now, emptyUntil) : Duration.ZERO;
                if (left.isPositive() && left.compareTo(RECHECK) <= 0) { // or else the clock was set back
                    waiting.add(topic);
                    return ClaimPermit.defer(left);
                }
                Rate rate = rates.apply(key);
                Taken taken = run("take tokens from", key, conn -> {
                    Taken first = take(conn, rate, maxTasks);
                    if (first != null) {
                        return first;
                    }
                    try (PreparedStatement ps = prepare(conn, SEED, key, rate)) {
                        ps.executeUpdate();
                    }
                    return take(conn, rate, maxTasks);
                });
                if (taken != null) {
                    recordSeen(taken.left, now);
                }
                if (taken != null && taken.granted > 0) {
                    emptyUntil = null;
                    return ClaimPermit.allow(taken.granted);
                }
                Duration wait = taken == null ? AFTER_ERROR : rate.untilWorthwhile(taken.left, maxTasks);
                wait = wait.compareTo(RECHECK) > 0 ? RECHECK : wait;
                emptyUntil = now.plus(wait);
                waiting.add(topic);
                return ClaimPermit.defer(wait);
            } finally {
                lock.unlock();
            }
        }

        private @Nullable Taken take(Connection conn, Rate rate, int maxTasks) throws SQLException {
            try (PreparedStatement ps = prepare(conn, TAKE, key, rate)) {
                ps.setInt(5, maxTasks);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? new Taken(rs.getInt(1), rs.getDouble(2)) : null;
                }
            }
        }

        Set<String> refund(String topic, int unused, boolean claimedNothing) {
            lock.lock();
            try {
                Instant now = context.clock().instant();
                Rate rate = rates.apply(key);
                Double remaining = run("give tokens back to", key, conn -> {
                    try (PreparedStatement ps = prepare(conn, REFUND, key, rate)) {
                        ps.setInt(5, unused);
                        try (ResultSet rs = ps.executeQuery()) {
                            return rs.next() ? rs.getDouble(1) : null;
                        }
                    }
                });
                if (remaining != null) {
                    recordSeen(remaining, now);
                }
                emptyUntil = null;
                return wake(waiting, topic, claimedNothing);
            } finally {
                lock.unlock();
            }
        }
    }

    private record Taken(int granted, double left) {}

    /** Every statement starts with the same four parameters. */
    private PreparedStatement prepare(Connection conn, String sql, String key, Rate rate) throws SQLException {
        PreparedStatement ps = conn.prepareStatement(sql);
        Duration offset = context.clockOffset();
        ps.setString(1, key.equals(RateLimit.SHARED) ? name : name + ":" + key);
        ps.setDouble(2, rate.burst());
        ps.setDouble(3, rate.perSecond());
        ps.setLong(4, offset.getSeconds() * 1_000_000L + offset.getNano() / 1_000L);
        return ps;
    }

    /** Null after an error, which is logged once until Postgres answers again. */
    private <R> @Nullable R run(String what, String key, ExtensionJdbc.SqlWork<@Nullable R> work) {
        try {
            R result = ExtensionJdbc.inAutoCommit(dataSource, work);
            if (failing) {
                failing = false;
                log.info("Rate limit '{}' reaches its buckets in Postgres again", name);
            }
            return result;
        } catch (SQLException e) {
            if (!failing) {
                failing = true;
                log.warn("Rate limit '{}' could not {} the bucket of '{}' in Postgres, and holds back its topics until it can: {}",
                    name, what, key.equals(RateLimit.SHARED) ? name : key, e.toString());
            }
            return null;
        }
    }

    /** Empties {@code waiting}, and returns whom of them to wake. */
    private static Set<String> wake(Set<String> waiting, String topic, boolean claimedNothing) {
        if (claimedNothing) {
            waiting.remove(topic);
        }
        Set<String> wake = Set.copyOf(waiting);
        waiting.clear();
        return wake;
    }

    private static String load(String name) {
        return ExtensionJdbc.loadSqlResource(PostgresBuckets.class, "sql/" + name + ".sql");
    }
}
