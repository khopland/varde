package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;

/**
 * Authoritative Postgres server clock with optional test offset applied in Java.
 *
 * <p>Uses Postgres's server time ({@code now()} / {@code clock_timestamp()}) so worker nodes
 * never suffer from JVM clock skew, without needing any custom Postgres clock functions or GUC settings.
 */
final class DbClock {

    private final Supplier<Duration> clockOffsetSupplier;

    DbClock(Supplier<Duration> clockOffsetSupplier) {
        this.clockOffsetSupplier = clockOffsetSupplier;
    }

    /** Transaction start time on the Postgres server plus any test clock offset. */
    Instant txNow(Connection conn) throws SQLException {
        return applyOffset(queryInstant(conn, "SELECT now()"));
    }

    /** Wall-clock time on the Postgres server plus any test clock offset. */
    Instant clockNow(Connection conn) throws SQLException {
        return applyOffset(queryInstant(conn, "SELECT clock_timestamp()"));
    }

    Duration offset() {
        Duration offset = clockOffsetSupplier.get();
        return offset != null ? offset : Duration.ZERO;
    }

    /** Test clock offset in microseconds (0 in production), for inline Postgres timestamp arithmetic. */
    long offsetMicros() {
        Duration offset = clockOffsetSupplier.get();
        if (offset == null || offset.isZero()) {
            return 0L;
        }
        return Math.addExact(Math.multiplyExact(offset.getSeconds(), 1_000_000L), offset.getNano() / 1_000L);
    }

    private Instant applyOffset(Instant serverInstant) {
        Duration offset = clockOffsetSupplier.get();
        if (offset != null && !offset.isZero()) {
            return serverInstant.plus(offset);
        }
        return serverInstant;
    }

    private static Instant queryInstant(Connection conn, String sql) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getTimestamp(1).toInstant();
        }
    }

    static @Nullable Timestamp toTimestamp(@Nullable Instant instant) {
        return instant != null ? Timestamp.from(instant) : null;
    }
}
