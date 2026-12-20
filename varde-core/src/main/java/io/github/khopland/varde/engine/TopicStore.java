package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.extension.InternalTopic;

import org.jspecify.annotations.Nullable;

/**
 * Topic registration, settings versioning, and config-drift inspection in plain Java + SQL.
 */
final class TopicStore {

    /** Maximum persisted topic ID supported by {@code int varde.topic.id}. */
    static final int MAX_TOPIC_ID = Integer.MAX_VALUE;
    private static final String SQLSTATE_NUMERIC_OUT_OF_RANGE = "22003";
    private static final String SQL_GET_OR_CREATE_TOPIC = Sql.load("topic/get_or_create_topic_insert");

    private final DbClock clock;
    private final boolean startNewTopicsPaused;

    TopicStore(DbClock clock) {
        this(clock, false);
    }

    TopicStore(DbClock clock, boolean startNewTopicsPaused) {
        this.clock = clock;
        this.startNewTopicsPaused = startNewTopicsPaused;
    }

    @Nullable Integer findTopicId(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ?")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : null;
            }
        }
    }

    int getOrCreateTopic(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_GET_OR_CREATE_TOPIC)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setString(2, name);
            ps.setBoolean(3, startNewTopicsPaused);
            ps.setBoolean(4, startNewTopicsPaused);
            ps.setString(5, name);
            ps.setString(6, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1);
                }
            }
        } catch (SQLException e) {
            throw translateTopicLimitOverflow(name, e);
        }
        // Only reached when a concurrent creator committed between NOT EXISTS and ON CONFLICT.
        Integer id = findTopicId(conn, name);
        if (id == null) {
            throw new SQLException("Failed to create or fetch topic: " + name);
        }
        return id;
    }

    int ensureTopic(Connection conn, String name, TopicOptions options) throws SQLException {
        int settingsVersion = options.settingsVersion();
        if (settingsVersion < 0) {
            throw new SQLException("Topic \"" + name + "\" settings_version must be >= 0 (got " + settingsVersion + ")", "22023");
        }
        Instant now = clock.txNow(conn);
        RetryPolicy rp = options.retryPolicy();
        Long budgetMs = rp.budget() != null ? rp.budget().toMillis() : null;

        TopicRow existing;
        while (true) {
            existing = lockTopicRow(conn, name);
            if (existing != null) {
                break;
            }
            Integer insertedId = tryInsertTopic(conn, name, options, rp, budgetMs, now);
            if (insertedId != null) {
                if (options.ordering() != Ordering.FIFO) {
                    ensureSingularShards(conn, insertedId);
                }
                return insertedId;
            }
        }

        // Adopt initial settings onto a producer-created stub (settings_version IS NULL) or upgrade to a higher version.
        if (existing.settingsVersion() == null || settingsVersion > existing.settingsVersion()) {
            String updateSql = Sql.load("topic/ensure_topic_update");
            try (PreparedStatement ps = conn.prepareStatement(updateSql)) {
                ps.setShort(1, options.ordering().code());
                ps.setLong(2, rp.initialDelay().toMillis());
                ps.setDouble(3, rp.multiplier());
                ps.setLong(4, rp.maxDelay().toMillis());
                ps.setDouble(5, rp.jitter());
                ps.setInt(6, rp.maxAttempts());
                if (budgetMs != null) {
                    ps.setLong(7, budgetMs);
                } else {
                    ps.setNull(7, Types.BIGINT);
                }
                int next = bindRetention(ps, 8, options.retention());
                ps.setBoolean(next++, options.replaceable());
                next = bindAutoRevive(ps, next, options.deadLetterAutoRevive());
                ps.setShort(next++, options.laneBlocking().code());
                setNullableInt(ps, next++, options.maxConcurrencyPerKey());
                ps.setInt(next, settingsVersion);
                ps.setInt(next + 1, existing.id());
                ps.executeUpdate();
            }
            if (options.ordering() != Ordering.FIFO) {
                ensureSingularShards(conn, existing.id());
            }
            if (existing.ordering() != options.ordering().code()) {
                try (PreparedStatement ps = conn.prepareStatement(Sql.load("topic/realign_lanes"))) {
                    ps.setInt(1, existing.id());
                    ps.setInt(2, existing.id());
                    ps.executeUpdate();
                }
            }
            if (existing.replaceable() != options.replaceable()) {
                // Every task carries the flag, so a REPLACE finds the tasks pushed before the topic became
                // replaceable. A push still in flight while this commits may keep the old value.
                try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE varde.run_queue SET replaceable = ? WHERE topic_id = ? AND replaceable <> ?")) {
                    ps.setBoolean(1, options.replaceable());
                    ps.setInt(2, existing.id());
                    ps.setBoolean(3, options.replaceable());
                    ps.executeUpdate();
                }
            }
            boolean startPaused = options.startPaused() != null ? options.startPaused() : startNewTopicsPaused;
            if (existing.settingsVersion() == null && startPaused) {
                try (PreparedStatement ps = conn.prepareStatement(
                    "UPDATE varde.topic SET paused_at = ?, paused_reason = ? WHERE id = ? AND paused_at IS NULL")) {
                    ps.setTimestamp(1, Timestamp.from(now));
                    ps.setString(2, "Started paused");
                    ps.setInt(3, existing.id());
                    ps.executeUpdate();
                }
            }
            return existing.id();
        }

        // Lower version (older node restarting during a rolling deploy): keep DB row intact; health() reports DEGRADED.
        if (settingsVersion < existing.settingsVersion()) {
            return existing.id();
        }

        // Same version: settings must match exactly, otherwise fail startup fast.
        List<String> diffs = diffSettings(options, existing);
        if (!diffs.isEmpty()) {
            throw new SQLException(
                "Topic \"" + name + "\" settings conflict at settings_version " + settingsVersion
                    + " (" + String.join("; ", diffs) + "). Bump settingsVersion to update stored topic settings.",
                PostgresProtocol.SQLSTATE_SETTINGS_CONFLICT
            );
        }
        return existing.id();
    }

    List<String> findTopicConfigDrifts(Connection conn, List<InternalTopic<?>> regs) throws SQLException {
        List<InternalTopic<?>> owned = new ArrayList<>();
        for (InternalTopic<?> reg : regs) {
            if (reg.options() != null) {
                owned.add(reg);
            }
        }
        if (owned.isEmpty()) {
            return List.of();
        }
        String[] names = new String[owned.size()];
        for (int i = 0; i < owned.size(); i++) {
            names[i] = owned.get(i).name();
        }
        Map<String, TopicRow> byName = new HashMap<>(owned.size() * 2);
        String sql = Sql.load("topic/find_topic_config_drifts").formatted(SETTINGS_COLUMNS);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("text", names));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    byName.put(rs.getString("name"), readTopicRow(0, rs));
                }
            }
        }
        List<String> drifts = new ArrayList<>();
        for (InternalTopic<?> reg : owned) {
            TopicOptions opts = Objects.requireNonNull(reg.options());
            TopicRow db = byName.get(reg.name());
            if (db == null) {
                drifts.add(reg.name() + ": topic row missing in DB");
                continue;
            }
            if (db.settingsVersion() != null && db.settingsVersion() != opts.settingsVersion()) {
                drifts.add(reg.name() + ": settings_version differs (local=" + opts.settingsVersion()
                    + ", db=" + db.settingsVersion() + ")");
            }
            for (String diff : diffSettings(opts, db)) {
                drifts.add(reg.name() + ": " + diff);
            }
        }
        return drifts;
    }

    private static @Nullable TopicRow lockTopicRow(Connection conn, String name) throws SQLException {
        String sql = Sql.load("topic/lock_topic_row").formatted(SETTINGS_COLUMNS);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                int id = rs.getInt(1);
                return new TopicRow(
                    id,
                    rs.getShort(2),
                    rs.getLong(3),
                    rs.getDouble(4),
                    rs.getLong(5),
                    rs.getDouble(6),
                    rs.getInt(7),
                    rs.getObject(8, Long.class),
                    rs.getObject(9, Integer.class),
                    readRetention(rs, 10),
                    rs.getBoolean(16),
                    readAutoRevive(rs, 17),
                    rs.getShort(19),
                    rs.getObject(20, Integer.class)
                );
            }
        }
    }

    private static TopicRow readTopicRow(int id, ResultSet rs) throws SQLException {
        return new TopicRow(
            id,
            rs.getShort(1),
            rs.getLong(2),
            rs.getDouble(3),
            rs.getLong(4),
            rs.getDouble(5),
            rs.getInt(6),
            rs.getObject(7, Long.class),
            rs.getObject(8, Integer.class),
            readRetention(rs, 9),
            rs.getBoolean(15),
            readAutoRevive(rs, 16),
            rs.getShort(18),
            rs.getObject(19, Integer.class)
        );
    }

    private @Nullable Integer tryInsertTopic(
        Connection conn,
        String name,
        TopicOptions options,
        RetryPolicy rp,
        @Nullable Long budgetMs,
        Instant now
    ) throws SQLException {
        String sql = Sql.load("topic/try_insert_topic").formatted(SETTINGS_COLUMNS);
        boolean startPaused = options.startPaused() != null ? options.startPaused() : startNewTopicsPaused;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            ps.setShort(2, options.ordering().code());
            ps.setLong(3, rp.initialDelay().toMillis());
            ps.setDouble(4, rp.multiplier());
            ps.setLong(5, rp.maxDelay().toMillis());
            ps.setDouble(6, rp.jitter());
            ps.setInt(7, rp.maxAttempts());
            if (budgetMs != null) {
                ps.setLong(8, budgetMs);
            } else {
                ps.setNull(8, Types.BIGINT);
            }
            int next = bindRetention(ps, 9, options.retention());
            ps.setBoolean(next++, options.replaceable());
            next = bindAutoRevive(ps, next, options.deadLetterAutoRevive());
            ps.setShort(next++, options.laneBlocking().code());
            setNullableInt(ps, next++, options.maxConcurrencyPerKey());
            ps.setInt(next, options.settingsVersion());
            ps.setTimestamp(next + 1, Timestamp.from(now));
            if (startPaused) {
                ps.setTimestamp(next + 2, Timestamp.from(now));
                ps.setString(next + 3, "Started paused");
            } else {
                ps.setNull(next + 2, Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setNull(next + 3, Types.VARCHAR);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : null;
            }
        } catch (SQLException e) {
            throw translateTopicLimitOverflow(name, e);
        }
    }

    static void ensureSingularShards(Connection conn, int topicId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO varde.singular_shard (topic_id, lane_shard) "
                + "SELECT ?, g::smallint FROM generate_series(0, 63) AS g ON CONFLICT DO NOTHING")) {
            ps.setInt(1, topicId);
            ps.executeUpdate();
        }
    }

    private static SQLException translateTopicLimitOverflow(String topicName, SQLException e) {
        if (SQLSTATE_NUMERIC_OUT_OF_RANGE.equals(e.getSQLState())) {
            return new SQLException(
                "Topic ID limit reached (max " + MAX_TOPIC_ID
                    + " topics per schema due to int varde.topic.id) while creating topic \""
                    + topicName + "\"",
                e.getSQLState(),
                e
            );
        }
        return e;
    }

    private static List<String> diffSettings(TopicOptions opts, TopicRow db) {
        List<String> diffs = new ArrayList<>();
        RetryPolicy rp = opts.retryPolicy();
        Long localBudget = rp.budget() != null ? rp.budget().toMillis() : null;

        if (db.ordering() != opts.ordering().code()) {
            Ordering dbOrdering = Ordering.fromCode(db.ordering());
            diffs.add("ordering (local=" + opts.ordering() + ", db=" + dbOrdering + ")");
        }
        if (db.laneBlocking() != opts.laneBlocking().code()) {
            LaneBlocking dbLb = LaneBlocking.fromCode(db.laneBlocking());
            diffs.add("lane_blocking (local=" + opts.laneBlocking() + ", db=" + dbLb + ")");
        }
        if (!Objects.equals(db.maxConcurrencyPerKey(), opts.maxConcurrencyPerKey())) {
            diffs.add("max_concurrency_per_key (local=" + opts.maxConcurrencyPerKey()
                + ", db=" + db.maxConcurrencyPerKey() + ")");
        }
        if (db.retryInitialMs() != rp.initialDelay().toMillis()) {
            diffs.add("retry_initial_ms (local=" + rp.initialDelay().toMillis() + ", db=" + db.retryInitialMs() + ")");
        }
        if (Double.compare(db.retryMultiplier(), rp.multiplier()) != 0) {
            diffs.add("retry_multiplier (local=" + rp.multiplier() + ", db=" + db.retryMultiplier() + ")");
        }
        if (db.retryMaxMs() != rp.maxDelay().toMillis()) {
            diffs.add("retry_max_ms (local=" + rp.maxDelay().toMillis() + ", db=" + db.retryMaxMs() + ")");
        }
        if (Double.compare(db.retryJitter(), rp.jitter()) != 0) {
            diffs.add("retry_jitter (local=" + rp.jitter() + ", db=" + db.retryJitter() + ")");
        }
        if (db.retryMaxAttempts() != rp.maxAttempts()) {
            diffs.add("retry_max_attempts (local=" + rp.maxAttempts() + ", db=" + db.retryMaxAttempts() + ")");
        }
        if (!Objects.equals(db.retryBudgetMs(), localBudget)) {
            diffs.add("retry_budget_ms (local=" + localBudget + ", db=" + db.retryBudgetMs() + ")");
        }
        Retention local = opts.retention();
        Retention stored = db.retention();
        diffDays(diffs, "succeeded_retention_days", local.succeeded(), stored.succeeded());
        diffDays(diffs, "filtered_retention_days", local.filtered(), stored.filtered());
        diffDays(diffs, "cancelled_retention_days", local.cancelled(), stored.cancelled());
        diffDays(diffs, "expired_retention_days", local.expired(), stored.expired());
        diffDays(diffs, "discarded_retention_days", local.discarded(), stored.discarded());
        diffDays(diffs, "dead_letter_retention_days", local.deadLetters(), stored.deadLetters());
        if (db.replaceable() != opts.replaceable()) {
            diffs.add("replaceable (local=" + opts.replaceable() + ", db=" + db.replaceable() + ")");
        }
        DeadLetterAutoRevive localAr = opts.deadLetterAutoRevive();
        DeadLetterAutoRevive dbAr = db.deadLetterAutoRevive();
        Long localArMs = localAr != null ? localAr.after().toMillis() : null;
        Long dbArMs = dbAr != null ? dbAr.after().toMillis() : null;
        Integer localArMax = localAr != null ? localAr.maxRevives() : null;
        Integer dbArMax = dbAr != null ? dbAr.maxRevives() : null;
        if (!Objects.equals(localArMs, dbArMs)) {
            diffs.add("dead_letter_auto_revive_ms (local=" + localArMs + ", db=" + dbArMs + ")");
        }
        if (!Objects.equals(localArMax, dbArMax)) {
            diffs.add("dead_letter_max_revives (local=" + localArMax + ", db=" + dbArMax + ")");
        }
        return diffs;
    }

    private static void diffDays(List<String> diffs, String column, @Nullable Duration local, @Nullable Duration db) {
        if (!Objects.equals(local, db)) {
            diffs.add(column + " (local=" + (local != null ? local.toDays() : null)
                + ", db=" + (db != null ? db.toDays() : null) + ")");
        }
    }

    /** Retention columns of {@code varde.topic}, in the order {@link #bindRetention} and {@link #readRetention} use. */
    static final String RETENTION_COLUMNS = "succeeded_retention_days, filtered_retention_days, cancelled_retention_days, "
        + "expired_retention_days, discarded_retention_days, dead_letter_retention_days";

    /**
     * {@link #RETENTION_COLUMNS}, {@code replaceable}, dead-letter auto-revive, {@code lane_blocking} and
     * {@code max_concurrency_per_key}.
     */
    static final String SETTINGS_COLUMNS = RETENTION_COLUMNS
        + ", replaceable, dead_letter_auto_revive_ms, dead_letter_max_revives, lane_blocking, max_concurrency_per_key";

    private static void setNullableInt(PreparedStatement ps, int index, @Nullable Integer value) throws SQLException {
        if (value != null) {
            ps.setInt(index, value);
        } else {
            ps.setNull(index, Types.INTEGER);
        }
    }

    /** Binds the two dead-letter auto-revive columns from {@code index}; returns the next free parameter index. */
    static int bindAutoRevive(PreparedStatement ps, int index, @Nullable DeadLetterAutoRevive ar) throws SQLException {
        if (ar != null) {
            ps.setLong(index, ar.after().toMillis());
            if (ar.maxRevives() != null) {
                ps.setInt(index + 1, ar.maxRevives());
            } else {
                ps.setNull(index + 1, Types.INTEGER);
            }
        } else {
            ps.setNull(index, Types.BIGINT);
            ps.setNull(index + 1, Types.INTEGER);
        }
        return index + 2;
    }

    /** Reads the two dead-letter auto-revive columns starting at {@code index}. */
    static @Nullable DeadLetterAutoRevive readAutoRevive(ResultSet rs, int index) throws SQLException {
        Long afterMs = rs.getObject(index, Long.class);
        Integer maxRevives = rs.getObject(index + 1, Integer.class);
        return afterMs != null ? new DeadLetterAutoRevive(Duration.ofMillis(afterMs), maxRevives) : null;
    }

    /** Binds the six retention columns from {@code index}; returns the next free parameter index. */
    static int bindRetention(PreparedStatement ps, int index, Retention r) throws SQLException {
        ps.setInt(index, (int) r.succeeded().toDays());
        ps.setInt(index + 1, (int) r.filtered().toDays());
        ps.setInt(index + 2, (int) r.cancelled().toDays());
        ps.setInt(index + 3, (int) r.expired().toDays());
        ps.setInt(index + 4, (int) r.discarded().toDays());
        if (r.deadLetters() != null) {
            ps.setInt(index + 5, (int) r.deadLetters().toDays());
        } else {
            ps.setNull(index + 5, Types.INTEGER);
        }
        return index + 6;
    }

    /** Reads the six retention columns starting at {@code index}. */
    static Retention readRetention(ResultSet rs, int index) throws SQLException {
        Integer deadLetterDays = rs.getObject(index + 5, Integer.class);
        return new Retention(
            Duration.ofDays(rs.getInt(index)),
            Duration.ofDays(rs.getInt(index + 1)),
            Duration.ofDays(rs.getInt(index + 2)),
            Duration.ofDays(rs.getInt(index + 3)),
            Duration.ofDays(rs.getInt(index + 4)),
            deadLetterDays != null ? Duration.ofDays(deadLetterDays) : null);
    }

    private record TopicRow(
        int id,
        short ordering,
        long retryInitialMs,
        double retryMultiplier,
        long retryMaxMs,
        double retryJitter,
        int retryMaxAttempts,
        @Nullable Long retryBudgetMs,
        @Nullable Integer settingsVersion,
        Retention retention,
        boolean replaceable,
        @Nullable DeadLetterAutoRevive deadLetterAutoRevive,
        short laneBlocking,
        @Nullable Integer maxConcurrencyPerKey
    ) {}
}
