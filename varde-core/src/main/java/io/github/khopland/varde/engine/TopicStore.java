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
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * Topic registration, settings versioning, and config-drift inspection in plain Java + SQL.
 */
final class TopicStore {

    private final DbClock clock;

    TopicStore(DbClock clock) {
        this.clock = clock;
    }

    @Nullable Short findTopicId(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ?")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    short getOrCreateTopic(Connection conn, String name) throws SQLException {
        Short existing = findTopicId(conn, name);
        if (existing != null) {
            return existing;
        }
        Instant now = clock.txNow(conn);
        String insertSql = """
            INSERT INTO varde.topic (name, created_at)
            VALUES (?, ?)
            ON CONFLICT (name) DO NOTHING
            """;
        try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
            ps.setString(1, name);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.executeUpdate();
        }
        Short id = findTopicId(conn, name);
        if (id == null) {
            throw new SQLException("Failed to create or fetch topic: " + name);
        }
        return id;
    }

    short ensureTopic(Connection conn, String name, TopicOptions options) throws SQLException {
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
            Short insertedId = tryInsertTopic(conn, name, options, rp, budgetMs, now);
            if (insertedId != null) {
                return insertedId;
            }
        }

        // Adopt initial settings onto a producer-created stub (settings_version IS NULL) or upgrade to a higher version.
        if (existing.settingsVersion() == null || settingsVersion > existing.settingsVersion()) {
            String updateSql = """
                UPDATE varde.topic
                SET ordering                  = ?,
                    block_lane_on_dead_letter = ?,
                    retry_initial_ms          = ?,
                    retry_multiplier          = ?,
                    retry_max_ms              = ?,
                    retry_jitter              = ?,
                    retry_max_attempts        = ?,
                    retry_budget_ms           = ?,
                    succeeded_retention_days  = ?,
                    filtered_retention_days   = ?,
                    cancelled_retention_days  = ?,
                    expired_retention_days    = ?,
                    discarded_retention_days  = ?,
                    dead_letter_retention_days = ?,
                    settings_version          = ?
                WHERE id = ?
                """;
            try (PreparedStatement ps = conn.prepareStatement(updateSql)) {
                ps.setShort(1, options.ordering().code());
                ps.setBoolean(2, options.blockLaneOnDeadLetter());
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
                ps.setInt(next, settingsVersion);
                ps.setShort(next + 1, existing.id());
                ps.executeUpdate();
            }
            if (existing.ordering() != options.ordering().code()) {
                String backfillSql = options.ordering() == Ordering.SINGULAR
                    ? "UPDATE varde.run_queue SET lane_shard = (hashtext(identifier) & 63)::smallint WHERE topic_id = ? AND lane_shard IS NULL"
                    : "UPDATE varde.run_queue SET lane_shard = NULL WHERE topic_id = ? AND lane_shard IS NOT NULL";
                try (PreparedStatement ps = conn.prepareStatement(backfillSql)) {
                    ps.setShort(1, existing.id());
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

    List<String> findTopicConfigDrifts(Connection conn, List<Varde.TopicRegistration<?>> regs) throws SQLException {
        List<String> drifts = new ArrayList<>();
        String sql = """
            SELECT ordering, block_lane_on_dead_letter,
                   retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
                   retry_max_attempts, retry_budget_ms, settings_version, %s
            FROM varde.topic
            WHERE name = ?
            """.formatted(RETENTION_COLUMNS);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (Varde.TopicRegistration<?> reg : regs) {
                TopicOptions opts = reg.options();
                if (opts == null) {
                    continue;
                }
                ps.setString(1, reg.ref().name());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        drifts.add(reg.ref().name() + ": topic row missing in DB");
                        continue;
                    }
                    TopicRow db = readTopicRow((short) 0, rs);
                    if (db.settingsVersion() != null && db.settingsVersion() != opts.settingsVersion()) {
                        drifts.add(reg.ref().name() + ": settings_version differs (local=" + opts.settingsVersion()
                            + ", db=" + db.settingsVersion() + ")");
                    }
                    for (String diff : diffSettings(opts, db)) {
                        drifts.add(reg.ref().name() + ": " + diff);
                    }
                }
            }
        }
        return drifts;
    }

    private static @Nullable TopicRow lockTopicRow(Connection conn, String name) throws SQLException {
        String sql = """
            SELECT id, ordering, block_lane_on_dead_letter,
                   retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
                   retry_max_attempts, retry_budget_ms, settings_version, %s
            FROM varde.topic
            WHERE name = ?
            FOR UPDATE
            """.formatted(RETENTION_COLUMNS);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                short id = rs.getShort(1);
                return new TopicRow(
                    id,
                    rs.getShort(2),
                    rs.getBoolean(3),
                    rs.getLong(4),
                    rs.getDouble(5),
                    rs.getLong(6),
                    rs.getDouble(7),
                    rs.getInt(8),
                    rs.getObject(9, Long.class),
                    rs.getObject(10, Integer.class),
                    readRetention(rs, 11)
                );
            }
        }
    }

    private static TopicRow readTopicRow(short id, ResultSet rs) throws SQLException {
        return new TopicRow(
            id,
            rs.getShort(1),
            rs.getBoolean(2),
            rs.getLong(3),
            rs.getDouble(4),
            rs.getLong(5),
            rs.getDouble(6),
            rs.getInt(7),
            rs.getObject(8, Long.class),
            rs.getObject(9, Integer.class),
            readRetention(rs, 10)
        );
    }

    private static @Nullable Short tryInsertTopic(
        Connection conn,
        String name,
        TopicOptions options,
        RetryPolicy rp,
        @Nullable Long budgetMs,
        Instant now
    ) throws SQLException {
        String sql = """
            INSERT INTO varde.topic (
                name, ordering, block_lane_on_dead_letter,
                retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
                retry_max_attempts, retry_budget_ms, %s,
                settings_version, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (name) DO NOTHING
            RETURNING id
            """.formatted(RETENTION_COLUMNS);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, name);
            ps.setShort(2, options.ordering().code());
            ps.setBoolean(3, options.blockLaneOnDeadLetter());
            ps.setLong(4, rp.initialDelay().toMillis());
            ps.setDouble(5, rp.multiplier());
            ps.setLong(6, rp.maxDelay().toMillis());
            ps.setDouble(7, rp.jitter());
            ps.setInt(8, rp.maxAttempts());
            if (budgetMs != null) {
                ps.setLong(9, budgetMs);
            } else {
                ps.setNull(9, Types.BIGINT);
            }
            int next = bindRetention(ps, 10, options.retention());
            ps.setInt(next, options.settingsVersion());
            ps.setTimestamp(next + 1, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    private static List<String> diffSettings(TopicOptions opts, TopicRow db) {
        List<String> diffs = new ArrayList<>();
        RetryPolicy rp = opts.retryPolicy();
        Long localBudget = rp.budget() != null ? rp.budget().toMillis() : null;

        if (db.ordering() != opts.ordering().code()) {
            Ordering dbOrdering = db.ordering() == 1 ? Ordering.SINGULAR : Ordering.FIFO;
            diffs.add("ordering (local=" + opts.ordering() + ", db=" + dbOrdering + ")");
        }
        if (db.blockLaneOnDeadLetter() != opts.blockLaneOnDeadLetter()) {
            diffs.add("block_lane_on_dead_letter (local=" + opts.blockLaneOnDeadLetter() + ", db=" + db.blockLaneOnDeadLetter() + ")");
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
        short id,
        short ordering,
        boolean blockLaneOnDeadLetter,
        long retryInitialMs,
        double retryMultiplier,
        long retryMaxMs,
        double retryJitter,
        int retryMaxAttempts,
        @Nullable Long retryBudgetMs,
        @Nullable Integer settingsVersion,
        Retention retention
    ) {}
}
