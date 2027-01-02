package io.github.khopland.varde.ui;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.Codes;
import io.github.khopland.varde.engine.EncodedPusher;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;

/**
 * Read/admin SQL queries for {@link VardeUiServer} covering core inspection extras (payloads)
 * and {@code varde-recurring}, without requiring a compile-time dependency on that module.
 */
final class UiQueries {

    private static final int QUERY_TIMEOUT_SECONDS = 5;
    private static final int MAX_PAYLOAD_PREVIEW_BYTES = 64 * 1024;
    /** As {@code RateLimitOverride.MAX_PER}. */
    private static final long MAX_PER_MS = Duration.ofNanos(Long.MAX_VALUE).toMillis();

    private UiQueries() {}

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement ps) throws SQLException;
    }

    @FunctionalInterface
    private interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    @FunctionalInterface
    private interface StatementWork<R extends @Nullable Object> {
        R run(PreparedStatement ps) throws SQLException;
    }

    /** What there is to show, and what the user may do. */
    record Capabilities(boolean recurring, boolean writable, boolean payloads, String user) {}

    record TaskPayload(
        String contentType,
        @Nullable String payloadText,
        int payloadBytes,
        boolean payloadTruncated,
        boolean payloadBinary,
        String headersJson,
        @Nullable Integer priority,
        @Nullable Instant runAt,
        @Nullable String lockedBy
    ) {}

    record ScheduleRow(
        String name,
        String topicName,
        String identifier,
        @Nullable String cronExpr,
        @Nullable Long intervalMs,
        String zoneId,
        boolean paused,
        Instant nextFireAt,
        @Nullable Instant lastFiredAt,
        Instant updatedAt
    ) {}

    record RateLimitRow(String topic, int permits, long perMs, int burst, Instant updatedAt) {}

    static boolean hasTable(DataSource ds, String schema, String table) {
        return Boolean.TRUE.equals(queryOne(ds, "SELECT to_regclass(? || '.' || ?) IS NOT NULL", ps -> {
            ps.setString(1, schema);
            ps.setString(2, table);
        }, rs -> rs.getBoolean(1), "Failed to detect UI capabilities"));
    }

    static List<RateLimitRow> listRateLimits(DataSource ds) {
        return queryList(ds,
            "SELECT topic_name, permits, per_ms, burst, updated_at FROM varde.rate_limit_override ORDER BY topic_name",
            UiQueries::readRateLimitRow, "Failed to list rate limits");
    }

    static RateLimitRow setRateLimit(
        DataSource ds, Varde varde, String topic, int permits, long perMs, int burst, @Nullable String updatedBy
    ) {
        if (permits < 1) {
            throw new IllegalArgumentException("permits must be >= 1");
        }
        if (perMs < 1) {
            throw new IllegalArgumentException("perMs must be >= 1");
        }
        if (perMs > MAX_PER_MS) { // the nodes would ignore it
            throw new IllegalArgumentException("perMs must be at most " + MAX_PER_MS);
        }
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be >= 1");
        }
        String sql = """
            INSERT INTO varde.rate_limit_override (topic_name, permits, per_ms, burst, updated_at, updated_by, revision)
            VALUES (?, ?, ?, ?, now(), ?, 1)
            ON CONFLICT (topic_name) DO UPDATE
            SET permits    = EXCLUDED.permits,
                per_ms     = EXCLUDED.per_ms,
                burst      = EXCLUDED.burst,
                updated_at = now(),
                updated_by = EXCLUDED.updated_by,
                revision   = varde.rate_limit_override.revision + 1
            RETURNING topic_name, permits, per_ms, burst, updated_at
            """;
        RateLimitRow saved = ExtensionJdbc.inTransaction(ds, "Failed to set rate limit for '" + topic + "'", conn ->
            withStatement(conn, sql, ps -> {
                ps.setString(1, topic);
                ps.setInt(2, permits);
                ps.setLong(3, perMs);
                ps.setInt(4, burst);
                ps.setString(5, updatedBy);
            }, ps -> {
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return readRateLimitRow(rs);
                }
            }));
        if (varde instanceof VardeEngine engine) {
            engine.announceGate(topic);
        }
        return saved;
    }

    static boolean clearRateLimit(DataSource ds, Varde varde, String topic) {
        String sql = "DELETE FROM varde.rate_limit_override WHERE topic_name = ?";
        boolean cleared = ExtensionJdbc.inTransaction(ds, "Failed to clear rate limit for '" + topic + "'", conn ->
            withStatement(conn, sql, ps -> ps.setString(1, topic), ps -> ps.executeUpdate() > 0));
        if (cleared && varde instanceof VardeEngine engine) {
            engine.announceGate(topic);
        }
        return cleared;
    }

    private static RateLimitRow readRateLimitRow(ResultSet rs) throws SQLException {
        return new RateLimitRow(
            rs.getString(1), rs.getInt(2), rs.getLong(3), rs.getInt(4), rs.getTimestamp(5).toInstant());
    }

    static @Nullable TaskPayload loadTaskPayload(DataSource ds, long taskId) {
        String sql = """
            SELECT t.content_type, COALESCE(octet_length(t.payload), 0) AS payload_len,
                   substring(t.payload FROM 1 FOR ?) AS payload_slice, t.headers::text AS headers_json,
                   t.priority, t.run_at, n.name AS locked_by
              FROM (
                  SELECT content_type, payload, headers, priority, run_at, node_id FROM varde.run_queue WHERE task_id = ?
                  UNION ALL
                  SELECT content_type, payload, headers, NULL, NULL, NULL FROM varde.task_outcome WHERE task_id = ? AND outcome > 0
              ) t
              LEFT JOIN varde.node n ON n.id = t.node_id
             LIMIT 1
            """;
        return queryOne(ds, sql, ps -> {
            ps.setInt(1, MAX_PAYLOAD_PREVIEW_BYTES);
            ps.setLong(2, taskId);
            ps.setLong(3, taskId);
        }, UiQueries::readTaskPayload, "Failed to load task payload");
    }

    private static TaskPayload readTaskPayload(ResultSet rs) throws SQLException {
        String contentType = rs.getString(1);
        int totalBytes = rs.getInt(2);
        byte[] slice = rs.getBytes(3);
        String headersJson = rs.getString(4);
        int rawPriority = rs.getInt(5);
        Integer priority = rs.wasNull() ? null : rawPriority;
        boolean truncated = totalBytes > MAX_PAYLOAD_PREVIEW_BYTES;
        boolean binary = slice != null && !isText(slice, truncated);
        return new TaskPayload(
            contentType != null ? contentType : "application/octet-stream",
            slice == null ? null : binary ? "<binary " + totalBytes + " bytes>" : new String(slice, StandardCharsets.UTF_8),
            totalBytes, truncated, binary,
            headersJson != null ? headersJson : "{}",
            priority, nullableInstant(rs, 6), rs.getString(7)
        );
    }

    static List<ScheduleRow> listSchedules(DataSource ds) {
        String sql = """
            SELECT name, topic_name, identifier, cron_expr, interval_ms, zone_id,
                   paused, next_fire_at, last_fired_at, updated_at
              FROM varde.schedule
             ORDER BY name ASC
             LIMIT 500
            """;
        return queryList(ds, sql, rs -> {
            long rawInterval = rs.getLong(5);
            Long intervalMs = rs.wasNull() ? null : rawInterval;
            return new ScheduleRow(
                rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), intervalMs,
                rs.getString(6), rs.getBoolean(7), rs.getTimestamp(8).toInstant(),
                nullableInstant(rs, 9), rs.getTimestamp(10).toInstant());
        }, "Failed to list schedules");
    }

    /**
     * Resuming skips the times that passed while the schedule was paused, as {@code VardeScheduler.resume} does. An
     * overdue fixed rate moves to its next slot here; an overdue cron schedule gets the {@code epoch} marker, and the
     * scheduler works out its next time after {@code updated_at} (this module cannot evaluate cron). Until it has, nothing
     * else may change {@code updated_at}.
     */
    static boolean setSchedulePaused(DataSource ds, String name, boolean paused) {
        String sql = paused
            ? "UPDATE varde.schedule SET paused = true, updated_at = now() WHERE name = ?"
            : """
                UPDATE varde.schedule
                   SET paused = false,
                       next_fire_at = CASE
                           WHEN NOT paused OR next_fire_at > now() THEN next_fire_at
                           WHEN interval_ms IS NULL THEN 'epoch'::timestamptz
                           ELSE COALESCE(phase_at, next_fire_at) + interval '1 millisecond' * (interval_ms
                               * (floor(extract(epoch FROM now() - COALESCE(phase_at, next_fire_at)) * 1000 / interval_ms) + 1))
                       END,
                       phase_at = CASE WHEN NOT paused OR next_fire_at > now() THEN phase_at END,
                       updated_at = CASE WHEN NOT paused AND next_fire_at = 'epoch' THEN updated_at ELSE now() END
                 WHERE name = ?
                """;
        return withStatement(ds, sql, ps -> ps.setString(1, name), "Failed to update schedule pause state",
            ps -> ps.executeUpdate() > 0);
    }

    /**
     * Pushes a schedule's task now, also while it is paused, and leaves its next time alone, as
     * {@code VardeScheduler.triggerNow} does. Returns false if there is no such schedule.
     */
    static boolean runScheduleNow(DataSource ds, Varde varde, String name) {
        VardeEngine engine = varde instanceof VardeEngine e ? e : null;
        EncodedPusher pusher = new EncodedPusher(engine != null ? engine::clockOffset : () -> Duration.ZERO);
        String sql = """
            UPDATE varde.schedule
               SET last_fired_at = ?, updated_at = CASE WHEN next_fire_at = 'epoch' THEN updated_at ELSE ? END
             WHERE name = ?
            RETURNING topic_name, identifier, content_type, payload, headers::text
            """;
        String topic = ExtensionJdbc.<@Nullable String>inTransaction(ds, "Failed to run schedule " + name, conn -> {
            Instant now = pusher.now(conn);
            return withStatement(conn, sql, ps -> {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setTimestamp(2, Timestamp.from(now));
                ps.setString(3, name);
            }, ps -> {
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    String topicName = rs.getString(1);
                    pusher.coalesce(conn, topicName, rs.getString(2), rs.getString(3), rs.getBytes(4), rs.getString(5), now);
                    return topicName;
                }
            });
        });
        if (topic != null && engine != null) {
            engine.announceReady(topic);
        }
        return topic != null;
    }

    /**
     * Whether all of these bytes are text, so that what is shown can be edited and stored again without changing the rest.
     * If they are {@code cut} off, a character may lack its end.
     */
    static boolean isText(byte[] bytes, boolean cut) {
        for (byte b : bytes) {
            if (b == 0) {
                return false;
            }
        }
        return StandardCharsets.UTF_8.newDecoder()
            .decode(ByteBuffer.wrap(bytes), CharBuffer.allocate(bytes.length), !cut).isUnderflow();
    }

    /** Metadata-only dead-letter query for the UI (skips detoasting/transferring bytea payloads and jsonb headers). */
    static List<UiJson.DeadLetterRow> listDeadLetterSummaries(DataSource dataSource, String topic, int limit) {
        String sql = """
            SELECT o.task_id, o.identifier, o.failures, o.completed_at, o.last_error
            FROM varde.task_outcome o
            JOIN varde.topic t ON t.id = o.topic_id
            WHERE t.name = ? AND o.outcome = 6
            ORDER BY o.completed_at DESC
            LIMIT ?
            """;
        return queryList(dataSource, sql, ps -> {
            ps.setString(1, topic);
            ps.setInt(2, limit);
        }, rs -> new UiJson.DeadLetterRow(
            rs.getLong(1), rs.getString(2), rs.getInt(3), rs.getTimestamp(4).toInstant(), rs.getString(5)),
            "Failed to list dead letters");
    }

    /**
     * What finished last in all topics together, latest first. It takes the first rows of each topic and outcome from the index,
     * and does not read payloads and headers.
     *
     * @param outcomes names of {@code TaskOutcome}, or {@code DEAD_LETTER}
     */
    static List<UiJson.FinishedRow> listLatestFinished(DataSource dataSource, List<String> outcomes, Instant from, int limit) {
        String sql = """
            SELECT t.name, w.name, o.task_id, o.identifier, o.failures, o.completed_at, o.last_error
            FROM varde.topic t
            -- In the order of their numbers in the table
            CROSS JOIN unnest(ARRAY['SUCCEEDED', 'CANCELLED', 'EXPIRED', 'DISCARDED', 'FILTERED', 'DEAD_LETTER'])
                WITH ORDINALITY AS w(name, outcome)
            CROSS JOIN LATERAL (
                SELECT f.task_id, f.identifier, f.failures, f.completed_at, f.last_error
                FROM varde.task_outcome f
                WHERE f.topic_id = t.id AND f.outcome = w.outcome::smallint AND f.completed_at >= ?
                ORDER BY f.completed_at DESC, f.task_id DESC
                LIMIT ?
            ) o
            WHERE w.name = ANY (?)
            ORDER BY o.completed_at DESC, o.task_id DESC
            LIMIT ?
            """;
        return queryList(dataSource, sql, ps -> {
            ps.setTimestamp(1, Timestamp.from(from));
            ps.setInt(2, limit);
            ps.setArray(3, ps.getConnection().createArrayOf("text", outcomes.toArray()));
            ps.setInt(4, limit);
        }, rs -> new UiJson.FinishedRow(rs.getString(1), rs.getString(2), rs.getLong(3), rs.getString(4), rs.getInt(5),
            rs.getTimestamp(6).toInstant(), rs.getString(7)), "Failed to list finished tasks");
    }

    /** Single aggregate SQL query on one connection — zero N+1 or nested pool checkouts. */
    static List<UiJson.TopicRow> listTopicSummaries(DataSource dataSource) {
        String sql = """
            SELECT t.name,
                   t.ordering,
                   COALESCE(rq.ready, 0) AS ready,
                   COALESCE(rq.active, 0) AS active,
                   COALESCE(rq.scheduled, 0) AS scheduled,
                   COALESCE(rq.suspended, 0) AS suspended,
                   COALESCE(dl.dead_letter, 0) AS dead_letter,
                   t.paused_at IS NOT NULL AS paused
            FROM varde.topic t
            LEFT JOIN (
                SELECT topic_id,
                       count(*) FILTER (WHERE stage = 0 AND node_id IS NULL) AS ready,
                       count(*) FILTER (WHERE node_id IS NOT NULL) AS active,
                       count(*) FILTER (WHERE stage = 2) AS scheduled,
                       count(*) FILTER (WHERE stage = 3) AS suspended
                FROM varde.run_queue
                GROUP BY topic_id
            ) rq ON rq.topic_id = t.id
            LEFT JOIN (
                SELECT topic_id, count(*) AS dead_letter
                FROM varde.task_outcome
                WHERE outcome = 6
                GROUP BY topic_id
            ) dl ON dl.topic_id = t.id
            ORDER BY t.name ASC
            """;
        return queryList(dataSource, sql, rs -> {
            String name = rs.getString(1);
            String ordering = Codes.ordering(rs.getShort(2)).name();
            return new UiJson.TopicRow(
                name, ordering, rs.getLong(3), rs.getLong(4), rs.getLong(5), rs.getLong(6), rs.getLong(7), rs.getBoolean(8));
        }, "Failed to list topics");
    }

    private static <T> List<T> queryList(DataSource ds, String sql, RowMapper<T> mapper, String failure) {
        return queryList(ds, sql, _ -> {}, mapper, failure);
    }

    private static <T> List<T> queryList(DataSource ds, String sql, Binder binder, RowMapper<T> mapper, String failure) {
        return withStatement(ds, sql, binder, failure, ps -> {
            List<T> rows = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(mapper.map(rs));
                }
            }
            return rows;
        });
    }

    private static <T> @Nullable T queryOne(DataSource ds, String sql, Binder binder, RowMapper<T> mapper, String failure) {
        return withStatement(ds, sql, binder, failure, ps -> {
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? mapper.map(rs) : null;
            }
        });
    }

    private static <R extends @Nullable Object> R withStatement(
        DataSource ds, String sql, Binder binder, String failure, StatementWork<R> work
    ) {
        try (Connection conn = ds.getConnection()) {
            return withStatement(conn, sql, binder, work);
        } catch (SQLException e) {
            throw new VardeException(failure, e);
        }
    }

    private static <R extends @Nullable Object> R withStatement(
        Connection conn, String sql, Binder binder, StatementWork<R> work
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            binder.bind(ps);
            return work.run(ps);
        }
    }

    private static @Nullable Instant nullableInstant(ResultSet rs, int column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column);
        return ts != null ? ts.toInstant() : null;
    }
}
