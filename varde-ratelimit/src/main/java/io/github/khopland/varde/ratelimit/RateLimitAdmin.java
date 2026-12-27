package io.github.khopland.varde.ratelimit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;

/**
 * Reads and writes live rate-limit overrides stored in {@code varde.rate_limit_override}.
 *
 * <p>Overrides take effect on every node whose {@link RateLimit} was built with
 * {@link RateLimit.Builder#syncFromDatabase()}.
 */
public final class RateLimitAdmin {

    private static final String LIST = load("override_list");
    private static final String GET = load("override_get");
    private static final String UPSERT = load("override_upsert");
    private static final String INSERT = load("override_insert");
    private static final String UPDATE = load("override_update");
    private static final String CLEAR = load("override_clear");

    private final DataSource dataSource;
    private final @Nullable VardeEngine engine;

    private RateLimitAdmin(DataSource dataSource, @Nullable VardeEngine engine) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.engine = engine;
    }

    /** Creates an admin handle backed by {@code varde}'s database and schema, waking workers on changes. */
    public static RateLimitAdmin of(Varde varde) {
        Objects.requireNonNull(varde, "varde");
        if (varde instanceof VardeEngine engine) {
            return new RateLimitAdmin(engine.schemaDataSource(), engine);
        }
        throw new IllegalArgumentException("Expected a Varde engine instance: " + varde.getClass().getName());
    }

    /** Creates an admin handle backed by {@code dataSource} using the default {@code varde} schema. */
    public static RateLimitAdmin of(DataSource dataSource) {
        return of(dataSource, SqlSchema.DEFAULT_NAME);
    }

    /** Creates an admin handle backed by {@code dataSource} using {@code schema}. */
    public static RateLimitAdmin of(DataSource dataSource, String schema) {
        return new RateLimitAdmin(SqlSchema.of(schema).wrap(Objects.requireNonNull(dataSource, "dataSource")), null);
    }

    /** Creates an admin handle using an already schema-wrapped {@link DataSource}. */
    static RateLimitAdmin wrapped(DataSource schemaDataSource) {
        return new RateLimitAdmin(schemaDataSource, null);
    }

    /** Lists all persisted rate-limit overrides, sorted by topic name. */
    public List<RateLimitOverride> list() {
        return ExtensionJdbc.inAutoCommit(dataSource, "Failed to list rate limit overrides", conn -> {
            List<RateLimitOverride> out = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(LIST); ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readRow(rs));
                }
            }
            return List.copyOf(out);
        });
    }

    /** Returns the override for {@code topic}, if any. */
    public Optional<RateLimitOverride> get(TopicRef<?> topic) {
        return get(Objects.requireNonNull(topic, "topic").name());
    }

    /** Returns the override for {@code topic}, if any. */
    public Optional<RateLimitOverride> get(String topic) {
        requireTopic(topic);
        return ExtensionJdbc.inAutoCommit(dataSource, "Failed to read rate limit override for '" + topic + "'",
            conn -> find(conn, topic));
    }

    /** Sets or updates the override for {@code topic} with {@code burst = permits}. */
    public RateLimitOverride set(TopicRef<?> topic, int permits, Duration per) {
        return set(Objects.requireNonNull(topic, "topic").name(), permits, per, permits, null, null);
    }

    /** Sets or updates the override for {@code topic} with {@code burst = permits}. */
    public RateLimitOverride set(String topic, int permits, Duration per) {
        return set(topic, permits, per, permits, null, null);
    }

    /** Sets or updates the override for {@code topic}. */
    public RateLimitOverride set(String topic, int permits, Duration per, int burst) {
        return set(topic, permits, per, burst, null, null);
    }

    /** Sets or updates the override for {@code topic}, recording {@code updatedBy}. */
    public RateLimitOverride set(String topic, int permits, Duration per, int burst, @Nullable String updatedBy) {
        return set(topic, permits, per, burst, updatedBy, null);
    }

    /**
     * Sets or updates the override for {@code topic}, optionally checking {@code expectedRevision}
     * ({@code 0} requires that no override exists yet; positive requires that exact revision; {@code null} skips check).
     *
     * @throws RateLimitConflictException if {@code expectedRevision} does not match
     */
    public RateLimitOverride set(
        String topic, int permits, Duration per, int burst, @Nullable String updatedBy, @Nullable Long expectedRevision
    ) {
        requireTopic(topic);
        if (permits < 1) {
            throw new IllegalArgumentException("permits must be >= 1");
        }
        if (Objects.requireNonNull(per, "per").compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("per must be >= 1ms");
        }
        if (per.compareTo(RateLimitOverride.MAX_PER) > 0) {
            throw new IllegalArgumentException("per must be at most " + RateLimitOverride.MAX_PER);
        }
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be >= 1");
        }
        checkRevision(expectedRevision);
        String by = updatedBy != null && !updatedBy.isBlank() ? updatedBy.trim() : null;
        long perMs = per.toMillis();

        RateLimitOverride saved = ExtensionJdbc.inTransaction(dataSource,
            "Failed to set rate limit override for '" + topic + "'", conn -> {
                Optional<RateLimitOverride> written;
                if (expectedRevision == null) {
                    written = executeUpsert(conn, UPSERT, topic, permits, perMs, burst, by);
                } else if (expectedRevision == 0L) {
                    written = executeUpsert(conn, INSERT, topic, permits, perMs, burst, by);
                } else {
                    written = executeUpdate(conn, topic, permits, perMs, burst, by, expectedRevision);
                }
                if (written.isPresent()) {
                    return written.get();
                }
                long actual = find(conn, topic).map(RateLimitOverride::revision).orElse(0L);
                throw new RateLimitConflictException(topic, actual, expectedRevision != null ? expectedRevision : 0L);
            });
        if (engine != null) {
            engine.announceGate(topic);
        }
        return saved;
    }

    /** Clears the override for {@code topic}, returning {@code true} if one existed. */
    public boolean clear(TopicRef<?> topic) {
        return clear(Objects.requireNonNull(topic, "topic").name(), null);
    }

    /** Clears the override for {@code topic}, returning {@code true} if one existed. */
    public boolean clear(String topic) {
        return clear(topic, null);
    }

    /**
     * Clears the override for {@code topic}, optionally checking {@code expectedRevision}.
     *
     * @throws RateLimitConflictException if {@code expectedRevision} does not match an existing override
     */
    public boolean clear(String topic, @Nullable Long expectedRevision) {
        requireTopic(topic);
        checkRevision(expectedRevision);
        boolean cleared = ExtensionJdbc.inTransaction(dataSource,
            "Failed to clear rate limit override for '" + topic + "'", conn -> {
                try (PreparedStatement ps = conn.prepareStatement(CLEAR)) {
                    ps.setString(1, topic);
                    if (expectedRevision == null) {
                        ps.setNull(2, Types.BIGINT);
                        ps.setNull(3, Types.BIGINT);
                    } else {
                        ps.setLong(2, expectedRevision);
                        ps.setLong(3, expectedRevision);
                    }
                    if (ps.executeUpdate() > 0) {
                        return true;
                    }
                }
                if (expectedRevision != null) {
                    Optional<RateLimitOverride> current = find(conn, topic);
                    if (current.isPresent()) {
                        throw new RateLimitConflictException(topic, current.get().revision(), expectedRevision);
                    }
                }
                return false;
            });
        if (cleared && engine != null) {
            engine.announceGate(topic);
        }
        return cleared;
    }

    private static Optional<RateLimitOverride> executeUpsert(
        Connection conn, String sql, String topic, int permits, long perMs, int burst, @Nullable String by
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, topic);
            ps.setInt(2, permits);
            ps.setLong(3, perMs);
            ps.setInt(4, burst);
            ps.setString(5, by);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readRow(rs)) : Optional.empty();
            }
        }
    }

    private static Optional<RateLimitOverride> executeUpdate(
        Connection conn, String topic, int permits, long perMs, int burst, @Nullable String by, long expectedRevision
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(UPDATE)) {
            ps.setInt(1, permits);
            ps.setLong(2, perMs);
            ps.setInt(3, burst);
            ps.setString(4, by);
            ps.setString(5, topic);
            ps.setLong(6, expectedRevision);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readRow(rs)) : Optional.empty();
            }
        }
    }

    private static Optional<RateLimitOverride> find(Connection conn, String topic) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(GET)) {
            ps.setString(1, topic);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readRow(rs)) : Optional.empty();
            }
        }
    }

    private static RateLimitOverride readRow(ResultSet rs) throws SQLException {
        Timestamp ts = rs.getTimestamp("updated_at");
        return new RateLimitOverride(
            rs.getString("topic_name"),
            rs.getInt("permits"),
            Duration.ofMillis(rs.getLong("per_ms")),
            rs.getInt("burst"),
            ts.toInstant(),
            rs.getString("updated_by"),
            rs.getLong("revision")
        );
    }

    private static void requireTopic(String topic) {
        if (Objects.requireNonNull(topic, "topic").isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
    }

    private static void checkRevision(@Nullable Long expectedRevision) {
        if (expectedRevision != null && expectedRevision < 0) {
            throw new IllegalArgumentException("expectedRevision must be >= 0");
        }
    }

    private static String load(String name) {
        return ExtensionJdbc.loadSqlResource(RateLimitAdmin.class, "sql/" + name + ".sql");
    }
}
