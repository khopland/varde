package io.github.khopland.varde.recurring;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.EncodedPusher;
import io.github.khopland.varde.engine.ExtensionJdbc;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Package-private JDBC store for {@code varde.schedule} persistence, queries, row mapping, and transactional firing.
 */
final class ScheduleStore {

    private static final Logger log = LoggerFactory.getLogger(ScheduleStore.class);

    /**
     * {@code next_fire_at} of a schedule whose next time is not worked out yet. The dashboard resumes an overdue cron
     * schedule with it, because it cannot evaluate cron: {@code updated_at} then holds when it was resumed, and stays as it is
     until a fire pass has worked out the time.
     */
    private static final Instant REALIGN = Instant.EPOCH;

    private static final String SELECT_SCHEDULE_INFO = """
        SELECT name, topic_name, identifier, cron_expr, interval_ms, zone_id,
               paused, next_fire_at, last_fired_at, updated_at
          FROM varde.schedule
        """;

    private static final String INSERT = """
        INSERT INTO varde.schedule (
            name, topic_name, identifier, cron_expr, interval_ms, zone_id,
            content_type, payload, headers, paused, next_fire_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, false, ?, ?)
        """;

    private static final String INSERT_OR_UPDATE = INSERT + """
        ON CONFLICT (name) DO UPDATE SET
            topic_name   = EXCLUDED.topic_name,
            identifier   = EXCLUDED.identifier,
            cron_expr    = EXCLUDED.cron_expr,
            interval_ms  = EXCLUDED.interval_ms,
            zone_id      = EXCLUDED.zone_id,
            content_type = EXCLUDED.content_type,
            payload      = EXCLUDED.payload,
            headers      = EXCLUDED.headers,
            next_fire_at = CASE
                WHEN varde.schedule.cron_expr IS NOT DISTINCT FROM EXCLUDED.cron_expr
                 AND varde.schedule.interval_ms IS NOT DISTINCT FROM EXCLUDED.interval_ms
                 AND varde.schedule.zone_id = EXCLUDED.zone_id
                THEN LEAST(varde.schedule.next_fire_at, EXCLUDED.next_fire_at)
                ELSE EXCLUDED.next_fire_at
            END,
            phase_at     = CASE
                WHEN varde.schedule.cron_expr IS NOT DISTINCT FROM EXCLUDED.cron_expr
                 AND varde.schedule.interval_ms IS NOT DISTINCT FROM EXCLUDED.interval_ms
                 AND varde.schedule.zone_id = EXCLUDED.zone_id
                THEN varde.schedule.phase_at
            END,
            updated_at   = CASE
                WHEN varde.schedule.next_fire_at = 'epoch' THEN varde.schedule.updated_at
                ELSE EXCLUDED.updated_at
            END
        """;

    private final DataSource dataSource;
    private final EncodedPusher pusher;
    private final Supplier<Duration> clockOffset;

    ScheduleStore(DataSource dataSource, Supplier<Duration> clockOffset) {
        this.dataSource = dataSource;
        this.clockOffset = clockOffset;
        this.pusher = new EncodedPusher(clockOffset);
    }

    record FiredEvent(String scheduleName, String topicName, long durationNanos) {}

    record FailedEvent(String scheduleName, String topicName, Throwable error, long durationNanos) {}

    /** What one fire pass did: {@code due} rows were claimed and {@code fired} of them pushed a task. */
    record FirePass(
        int due,
        int fired,
        Set<String> firedTopics,
        List<FiredEvent> firedEvents,
        List<FailedEvent> failedEvents
    ) {}

    void register(
        RecurringSchedule<?> schedule,
        String contentType,
        byte @Nullable [] payloadBytes,
        String headersJson
    ) {
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to register schedule " + schedule.name(), conn -> {
            // Lock first, then read the clock: a time that another node fires meanwhile is then over, not the next one.
            // A new schedule has no row to lock, so if another node adds it first, this starts over and locks that one
            boolean written = false;
            while (!written) {
                written = write(conn, lock(conn, schedule.name()) ? INSERT_OR_UPDATE : INSERT + "ON CONFLICT (name) DO NOTHING",
                    schedule, contentType, payloadBytes, headersJson);
            }
        });
    }

    private static boolean lock(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM varde.schedule WHERE name = ? FOR UPDATE")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private boolean write(
        Connection conn, String sql, RecurringSchedule<?> schedule, String contentType, byte @Nullable [] payloadBytes,
        String headersJson
    ) throws SQLException {
        Instant now = currentTime(conn);
        Instant nextFire = VardeScheduler.computeNextFire(
            schedule.cron(), schedule.interval(), schedule.zone(), now, null);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schedule.name());
            ps.setString(2, schedule.topicName());
            ps.setString(3, schedule.identifier());
            ps.setString(4, schedule.cron() != null ? schedule.cron().expression() : null);
            if (schedule.interval() != null) {
                ps.setLong(5, schedule.interval().toMillis());
            } else {
                ps.setNull(5, Types.BIGINT);
            }
            ps.setString(6, schedule.zone().getId());
            ps.setString(7, contentType);
            ps.setBytes(8, payloadBytes);
            ps.setString(9, headersJson);
            ps.setTimestamp(10, Timestamp.from(nextFire));
            ps.setTimestamp(11, Timestamp.from(now));
            return ps.executeUpdate() > 0;
        }
    }

    int pruneExcept(Collection<String> activeScheduleNames) {
        return ExtensionJdbc.inAutoCommit(dataSource, "Failed to prune schedules", conn -> {
            if (activeScheduleNames.isEmpty()) {
                try (Statement st = conn.createStatement()) {
                    return st.executeUpdate("DELETE FROM varde.schedule");
                }
            }
            Array arr = conn.createArrayOf("text", activeScheduleNames.toArray(String[]::new));
            try (PreparedStatement ps = conn.prepareStatement(
                "DELETE FROM varde.schedule WHERE NOT (name = ANY(?))")) {
                ps.setArray(1, arr);
                return ps.executeUpdate();
            } finally {
                arr.free();
            }
        });
    }

    List<ScheduleInfo> list() {
        return query("Failed to list schedules", conn -> {
            try (PreparedStatement ps = conn.prepareStatement(SELECT_SCHEDULE_INFO + "ORDER BY name ASC");
                 ResultSet rs = ps.executeQuery()) {
                List<ScheduleInfo> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(readScheduleInfo(rs));
                }
                return List.copyOf(out);
            }
        });
    }

    Optional<ScheduleInfo> find(String name) {
        return query("Failed to find schedule " + name, conn -> {
            try (PreparedStatement ps = conn.prepareStatement(SELECT_SCHEDULE_INFO + "WHERE name = ?")) {
                ps.setString(1, name);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? Optional.of(readScheduleInfo(rs)) : Optional.empty();
                }
            }
        });
    }

    boolean triggerNow(String name, Consumer<String> onTopicResolved) {
        return ExtensionJdbc.inTransaction(dataSource, "Failed to trigger schedule " + name, conn -> {
            Instant now = pusher.now(conn);
            try (PreparedStatement sel = conn.prepareStatement("""
                SELECT topic_name, identifier, content_type, payload, headers::text
                  FROM varde.schedule
                 WHERE name = ?
                   FOR UPDATE
                """)) {
                sel.setString(1, name);
                try (ResultSet rs = sel.executeQuery()) {
                    if (!rs.next()) {
                        return false;
                    }
                    String topicName = rs.getString(1);
                    onTopicResolved.accept(topicName);
                    pusher.coalesce(conn, topicName, rs.getString(2), rs.getString(3), rs.getBytes(4), rs.getString(5),
                        now);
                }
            }
            try (PreparedStatement upd = conn.prepareStatement("""
                UPDATE varde.schedule
                   SET last_fired_at = ?, updated_at = CASE WHEN next_fire_at = 'epoch' THEN updated_at ELSE ? END
                 WHERE name = ?
                """)) {
                upd.setTimestamp(1, Timestamp.from(now));
                upd.setTimestamp(2, Timestamp.from(now));
                upd.setString(3, name);
                upd.executeUpdate();
            }
            return true;
        });
    }

    boolean pause(String name) {
        return ExtensionJdbc.inAutoCommit(dataSource, "Failed to pause schedule " + name, conn -> {
            Instant now = pusher.now(conn);
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.schedule SET paused = true, updated_at = ? WHERE name = ? AND NOT paused")) {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setString(2, name);
                return ps.executeUpdate() > 0;
            }
        });
    }

    boolean resume(String name) {
        return ExtensionJdbc.inTransaction(dataSource, "Failed to resume schedule " + name, conn -> resume(conn, name));
    }

    private boolean resume(Connection conn, String name) throws SQLException {
        Instant now = pusher.now(conn);
        Instant nextFire;
        boolean realigned = false;
        try (PreparedStatement sel = conn.prepareStatement("""
            SELECT cron_expr, interval_ms, zone_id, next_fire_at, phase_at
              FROM varde.schedule
             WHERE name = ? AND paused
               FOR UPDATE
            """)) {
            sel.setString(1, name);
            try (ResultSet rs = sel.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                nextFire = rs.getTimestamp(4).toInstant();
                if (!nextFire.isAfter(now)) {
                    Timestamp phase = rs.getTimestamp(5);
                    try {
                        nextFire = VardeScheduler.computeNextFire(rs.getString(1), intervalOrNull(rs, 2),
                            rs.getString(3), now, phase != null ? phase.toInstant() : nextFire);
                        realigned = true;
                    } catch (RuntimeException e) {
                        // An unusable spec still resumes: the fire pass reports it and backs it off like any other
                        log.warn("Resumed schedule '{}' without a next time: {}", name, e.getMessage());
                    }
                }
            }
        }
        try (PreparedStatement upd = conn.prepareStatement("""
            UPDATE varde.schedule
               SET paused = false, next_fire_at = ?, phase_at = CASE WHEN ? THEN NULL ELSE phase_at END, updated_at = ?
             WHERE name = ?
            """)) {
            upd.setTimestamp(1, Timestamp.from(nextFire));
            upd.setBoolean(2, realigned);
            upd.setTimestamp(3, Timestamp.from(now));
            upd.setString(4, name);
            return upd.executeUpdate() > 0;
        }
    }

    boolean delete(String name) {
        return ExtensionJdbc.inAutoCommit(dataSource, "Failed to delete schedule " + name, conn -> {
            try (PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.schedule WHERE name = ?")) {
                ps.setString(1, name);
                return ps.executeUpdate() > 0;
            }
        });
    }

    FirePass fireDue(int limit, Duration errorBackoff) {
        return ExtensionJdbc.inTransaction(dataSource, "Failed to fire due recurring schedules", conn -> {
            Set<String> firedTopics = new LinkedHashSet<>();
            List<FiredEvent> firedEvents = new ArrayList<>();
            List<FailedEvent> failedEvents = new ArrayList<>();
            int due = 0;
            int fired = 0;
            Instant now = pusher.now(conn);
            // Ids of topics whose row fired in this pass: a rolled-back row may have created its topic, and an
            // id kept between passes could belong to a topic that was deleted since.
            try (PreparedStatement sel = conn.prepareStatement("""
                SELECT name, topic_name, identifier, cron_expr, interval_ms, zone_id,
                       content_type, payload, headers::text, next_fire_at, phase_at, updated_at
                FROM varde.schedule
                WHERE NOT paused AND next_fire_at <= ?
                ORDER BY next_fire_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
                """);
                 PreparedStatement firedUpd = conn.prepareStatement("""
                UPDATE varde.schedule
                   SET last_fired_at = ?, next_fire_at = ?, phase_at = NULL, updated_at = ?
                 WHERE name = ?
                """);
                 PreparedStatement realignUpd = conn.prepareStatement(
                     "UPDATE varde.schedule SET next_fire_at = ?, updated_at = ? WHERE name = ?");
                 PreparedStatement backoffUpd = conn.prepareStatement("""
                UPDATE varde.schedule
                   SET phase_at = COALESCE(phase_at, ?), next_fire_at = ?, updated_at = ?
                 WHERE name = ?
                """)) {
                sel.setTimestamp(1, Timestamp.from(now));
                sel.setInt(2, limit);
                try (ResultSet rs = sel.executeQuery()) {
                    while (rs.next()) {
                        due++;
                        String name = rs.getString(1);
                        String topicName = rs.getString(2);
                        long rowStarted = System.nanoTime();
                        Instant slot = null;
                        Savepoint sp = conn.setSavepoint();
                        try {
                            String cronExpr = rs.getString(4);
                            Duration interval = intervalOrNull(rs, 5);
                            String zone = rs.getString(6);
                            Instant dueAt = rs.getTimestamp(10).toInstant();
                            Timestamp phase = rs.getTimestamp(11);
                            if (dueAt.equals(REALIGN)) {
                                Instant resumedAt = rs.getTimestamp(12).toInstant();
                                dueAt = VardeScheduler.computeNextFire(cronExpr, interval, zone, resumedAt, null);
                                if (dueAt.isAfter(now)) {
                                    realignUpd.setTimestamp(1, Timestamp.from(dueAt));
                                    realignUpd.setTimestamp(2, Timestamp.from(now));
                                    realignUpd.setString(3, name);
                                    realignUpd.executeUpdate();
                                    conn.releaseSavepoint(sp);
                                    continue;
                                }
                            }
                            slot = phase != null ? phase.toInstant() : dueAt;
                            Instant nextFire = VardeScheduler.computeNextFire(cronExpr, interval, zone, now, slot);

                            // Enqueue pre-encoded bytes atomically via coalescing push
                            pusher.coalesce(
                                conn, topicName, rs.getString(3), rs.getString(7), rs.getBytes(8), rs.getString(9), slot);

                            firedUpd.setTimestamp(1, Timestamp.from(now));
                            firedUpd.setTimestamp(2, Timestamp.from(nextFire));
                            firedUpd.setTimestamp(3, Timestamp.from(now));
                            firedUpd.setString(4, name);
                            firedUpd.executeUpdate();
                            conn.releaseSavepoint(sp);
                            firedTopics.add(topicName);
                            firedEvents.add(new FiredEvent(name, topicName, System.nanoTime() - rowStarted));
                            fired++;
                        } catch (Throwable rowErr) {
                            log.warn("Failed to fire schedule '{}' (backing off {}s): {}",
                                name, errorBackoff.toSeconds(), rowErr.getMessage());
                            conn.rollback(sp);
                            conn.releaseSavepoint(sp);
                            // The retry time is not on the schedule's grid, so remember the slot it was due in
                            backoffUpd.setTimestamp(1, slot != null ? Timestamp.from(slot) : null);
                            backoffUpd.setTimestamp(2, Timestamp.from(now.plus(errorBackoff)));
                            backoffUpd.setTimestamp(3, Timestamp.from(now));
                            backoffUpd.setString(4, name);
                            backoffUpd.executeUpdate();
                            failedEvents.add(new FailedEvent(name, topicName != null ? topicName : "", rowErr,
                                System.nanoTime() - rowStarted));
                        }
                    }
                }
            }
            return new FirePass(due, fired, firedTopics, firedEvents, failedEvents);
        });
    }

    int resetScheduleState() {
        return ExtensionJdbc.inTransaction(dataSource, "Failed to reset recurring schedule state", conn -> {
            int count = 0;
            Instant now = pusher.now(conn);
            try (PreparedStatement sel = conn.prepareStatement(
                     "SELECT name, cron_expr, interval_ms, zone_id FROM varde.schedule FOR UPDATE");
                 PreparedStatement upd = conn.prepareStatement(
                     "UPDATE varde.schedule SET last_fired_at = NULL, next_fire_at = ?, phase_at = NULL, updated_at = ? WHERE name = ?");
                 ResultSet rs = sel.executeQuery()) {
                while (rs.next()) {
                    Instant nextFire = VardeScheduler.computeNextFire(
                        rs.getString(2), intervalOrNull(rs, 3), rs.getString(4), now, null);
                    upd.setTimestamp(1, Timestamp.from(nextFire));
                    upd.setTimestamp(2, Timestamp.from(now));
                    upd.setString(3, rs.getString(1));
                    count += upd.executeUpdate();
                }
            }
            return count;
        });
    }

    /** Milliseconds until the next schedule is due (zero or less if it already is), or null when there is none. */
    @Nullable Long millisUntilNextFire() {
        return query("Failed to query next_fire_at", conn -> {
            try (PreparedStatement ps = conn.prepareStatement(
                     "SELECT min(next_fire_at), clock_timestamp() FROM varde.schedule WHERE NOT paused");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                Timestamp next = rs.getTimestamp(1);
                if (next == null) {
                    return null;
                }
                return Duration.between(withOffset(rs.getTimestamp(2)), next.toInstant()).toMillis();
            }
        });
    }

    private <R extends @Nullable Object> R query(String failure, ExtensionJdbc.SqlWork<R> work) {
        try (Connection conn = dataSource.getConnection()) {
            return work.run(conn);
        } catch (SQLException e) {
            throw new VardeException(failure, e);
        }
    }

    /** The time of this statement, where {@link EncodedPusher#now} is that of the start of the transaction. */
    private Instant currentTime(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT clock_timestamp()"); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return withOffset(rs.getTimestamp(1));
        }
    }

    private Instant withOffset(Timestamp databaseTime) {
        Duration offset = clockOffset.get();
        return databaseTime.toInstant().plus(offset != null ? offset : Duration.ZERO);
    }

    private static ScheduleInfo readScheduleInfo(ResultSet rs) throws SQLException {
        Timestamp lastFired = rs.getTimestamp(9);
        return new ScheduleInfo(
            rs.getString(1),
            rs.getString(2),
            rs.getString(3),
            rs.getString(4),
            intervalOrNull(rs, 5),
            ZoneId.of(rs.getString(6)),
            rs.getBoolean(7),
            rs.getTimestamp(8).toInstant(),
            lastFired != null ? lastFired.toInstant() : null,
            rs.getTimestamp(10).toInstant()
        );
    }

    private static @Nullable Duration intervalOrNull(ResultSet rs, int column) throws SQLException {
        long intervalMs = rs.getLong(column);
        return rs.wasNull() ? null : Duration.ofMillis(intervalMs);
    }
}
