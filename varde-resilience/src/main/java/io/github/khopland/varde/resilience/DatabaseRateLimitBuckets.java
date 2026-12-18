package io.github.khopland.varde.resilience;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;

import io.github.khopland.varde.extension.ClaimGate;

import org.jspecify.annotations.Nullable;

/**
 * Postgres-backed continuous-refill token bucket store for {@link RateLimit.Builder#acrossNodes()}.
 *
 * <p>Uses single-statement auto-commit SQL against {@code varde.rate_limit_bucket} ({@code fillfactor = 50}
 * for HOT updates). Denied claims skip the {@code UPDATE} (zero WAL writes) and return the exact remaining
 * fractional tokens so workers defer until the next token is due.
 */
final class DatabaseRateLimitBuckets {

    private static final long MIN_DEFER_NANOS = 1_000_000L;

    static final String SQL_SEED = load("rate_limit_seed");
    static final String SQL_TAKE = load("rate_limit_take");
    static final String SQL_REFUND = load("rate_limit_refund");
    static final String SQL_PEEK = load("rate_limit_peek");

    private DatabaseRateLimitBuckets() {}

    static ClaimGate.ClaimPermit take(
        DataSource dataSource,
        String bucketKey,
        double capacity,
        double tokensPerSec,
        int maxTasks,
        long clockOffsetMicros
    ) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try {
                TakeResult result = executeTake(conn, bucketKey, capacity, tokensPerSec, maxTasks, clockOffsetMicros);
                if (result == null) {
                    seed(conn, bucketKey, capacity, clockOffsetMicros);
                    result = executeTake(conn, bucketKey, capacity, tokensPerSec, maxTasks, clockOffsetMicros);
                }
                if (result == null) {
                    return ClaimGate.ClaimPermit.defer(Duration.ofMillis(10));
                }
                if (result.granted() > 0) {
                    return ClaimGate.ClaimPermit.allow(result.granted());
                }
                double missing = Math.max(0.0, 1.0 - result.avail());
                long nanos = missing == 0.0
                    ? MIN_DEFER_NANOS
                    : (long) Math.ceil((missing / tokensPerSec) * 1_000_000_000.0);
                return ClaimGate.ClaimPermit.defer(Duration.ofNanos(Math.max(MIN_DEFER_NANOS, nanos)));
            } finally {
                if (!prevAuto) {
                    conn.setAutoCommit(false);
                }
            }
        }
    }

    static void refund(
        DataSource dataSource,
        String bucketKey,
        double capacity,
        double tokensPerSec,
        int unused,
        long clockOffsetMicros
    ) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try (PreparedStatement ps = conn.prepareStatement(SQL_REFUND)) {
                ps.setString(1, bucketKey);
                ps.setDouble(2, capacity);
                ps.setDouble(3, tokensPerSec);
                ps.setInt(4, unused);
                ps.setLong(5, clockOffsetMicros);
                ps.executeUpdate();
            } finally {
                if (!prevAuto) {
                    conn.setAutoCommit(false);
                }
            }
        }
    }

    static int peek(
        DataSource dataSource,
        String bucketKey,
        double capacity,
        double tokensPerSec,
        long clockOffsetMicros
    ) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try (PreparedStatement ps = conn.prepareStatement(SQL_PEEK)) {
                ps.setDouble(1, capacity);
                ps.setLong(2, clockOffsetMicros);
                ps.setDouble(3, tokensPerSec);
                ps.setString(4, bucketKey);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return (int) Math.floor(rs.getDouble(1));
                    }
                    return (int) Math.floor(capacity);
                }
            } finally {
                if (!prevAuto) {
                    conn.setAutoCommit(false);
                }
            }
        }
    }

    static long toMicros(Duration duration) {
        return duration.getSeconds() * 1_000_000L + duration.getNano() / 1_000L;
    }

    private static @Nullable TakeResult executeTake(
        Connection conn,
        String bucketKey,
        double capacity,
        double tokensPerSec,
        int maxTasks,
        long clockOffsetMicros
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_TAKE)) {
            ps.setString(1, bucketKey);
            ps.setDouble(2, capacity);
            ps.setDouble(3, tokensPerSec);
            ps.setInt(4, maxTasks);
            ps.setLong(5, clockOffsetMicros);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new TakeResult(rs.getInt(1), rs.getDouble(2));
            }
        }
    }

    private static void seed(
        Connection conn,
        String bucketKey,
        double capacity,
        long clockOffsetMicros
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_SEED)) {
            ps.setString(1, bucketKey);
            ps.setDouble(2, capacity);
            ps.setLong(3, clockOffsetMicros);
            ps.executeUpdate();
        }
    }

    private record TakeResult(int granted, double avail) {}

    private static String load(String name) {
        String path = "sql/" + name + ".sql";
        try (InputStream in = DatabaseRateLimitBuckets.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Missing SQL resource: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load SQL resource: " + path, e);
        }
    }
}
