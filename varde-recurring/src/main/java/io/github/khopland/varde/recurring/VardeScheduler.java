package io.github.khopland.varde.recurring;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.PostgresProtocol;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * SQL-native recurring scheduler backed by {@code varde.schedule}.
 *
 * <p>Claims due schedules using {@code WHERE NOT paused AND next_fire_at <= ?
 * FOR UPDATE SKIP LOCKED}, enqueues each task via {@link PostgresProtocol#pushBatch} (coalescing)
 * in the same transaction with per-row savepoint isolation, wakes workers post-commit,
 * and sleeps event-driven until {@code min(next_fire_at)}.
 */
public final class VardeScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(VardeScheduler.class);
    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/recurring/db/V001__varde_recurring.sql";
    private static final Duration ERROR_BACKOFF = Duration.ofSeconds(60);
    private static final int FIRE_LIMIT = 50;
    private static final long MIN_SLEEP_MS = 50L;
    private static final long MAX_SLEEP_MS = 30_000L;
    /** Longest wait between looks at due schedules that another node holds. */
    private static final long MAX_CONTENDED_SLEEP_MS = 1_000L;
    /**
     * {@code next_fire_at} of a schedule whose next time is not worked out yet. The dashboard resumes an overdue cron
     * schedule with it, because it cannot evaluate cron: {@code updated_at} then holds when it was resumed.
     */
    private static final Instant REALIGN = Instant.EPOCH;
    private static final Duration SHUTDOWN_JOIN_TIMEOUT = Duration.ofSeconds(5);

    private final DataSource dataSource;
    private final Varde varde;
    private final PayloadCodecs codecs;
    private final PostgresProtocol protocol;
    private final Supplier<Duration> clockOffset;
    private final boolean migrateSchema;

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ReentrantLock fireLock = new ReentrantLock();
    private final ReentrantLock wakeLock = new ReentrantLock();
    private final Condition wakeCond = wakeLock.newCondition();
    private final AtomicLong wakeEpoch = new AtomicLong();
    private volatile @Nullable Thread loopThread;

    public VardeScheduler(
        DataSource dataSource,
        Varde varde,
        PayloadCodecs codecs,
        Supplier<Duration> clockOffsetSupplier,
        boolean migrateSchema
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        // Same schema as the engine: schedules live next to its tables
        this.dataSource = SqlSchema.of(varde.schema()).wrap(Objects.requireNonNull(dataSource, "dataSource"));
        this.codecs = PayloadCodecs.chain(List.of(Objects.requireNonNull(codecs, "codecs"), PayloadCodecs.builtIn()));
        this.clockOffset = Objects.requireNonNull(clockOffsetSupplier, "clockOffsetSupplier");
        this.protocol = PostgresProtocol.create(clockOffsetSupplier);
        this.migrateSchema = migrateSchema;
    }

    public static void migrate(DataSource dataSource) {
        String sql = loadResource();
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(1003, 10)");
                st.execute(sql);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate varde.schedule table", e);
        }
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        closed.set(false);
        if (migrateSchema) {
            migrate(dataSource);
        }
        this.loopThread = Thread.ofVirtual().name("varde-scheduler").start(this::runLoop);
    }

    /** True after {@link #start()} and before {@link #close()}. */
    public boolean isRunning() {
        return started.get() && !closed.get();
    }

    /** Registers or updates a recurring schedule in {@code varde.schedule}, preserving headers (H-E). */
    public <T> void register(RecurringSchedule<T> schedule) {
        Objects.requireNonNull(schedule, "schedule");
        PayloadCodec<T> codec = resolveCodec(schedule.payloadType());
        byte[] payloadBytes = schedule.payload() != null ? codec.encode(schedule.payload()) : null;
        String headersJson = encodeHeadersJson(schedule.headers());

        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                Instant now = protocol.dbNow(conn);
                Instant nextFire = computeNextFire(schedule.cron(), schedule.interval(), schedule.zone(), now, null);
                try (PreparedStatement ps = conn.prepareStatement("""
                    INSERT INTO varde.schedule (
                        name, topic_name, identifier, cron_expr, interval_ms, zone_id,
                        content_type, payload, headers, paused, next_fire_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, false, ?, ?)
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
                            WHEN varde.schedule.interval_ms IS NOT DISTINCT FROM EXCLUDED.interval_ms
                            THEN varde.schedule.phase_at
                        END,
                        updated_at   = EXCLUDED.updated_at
                    """)) {
                    ps.setString(1, schedule.name());
                    ps.setString(2, schedule.topicName());
                    ps.setString(3, schedule.identifier());
                    ps.setString(4, schedule.cron() != null ? schedule.cron().expression() : null);
                    if (schedule.interval() != null) {
                        ps.setLong(5, schedule.interval().toMillis());
                    } else {
                        ps.setNull(5, java.sql.Types.BIGINT);
                    }
                    ps.setString(6, schedule.zone().getId());
                    ps.setString(7, codec.contentType());
                    ps.setBytes(8, payloadBytes);
                    ps.setString(9, headersJson);
                    ps.setTimestamp(10, Timestamp.from(nextFire));
                    ps.setTimestamp(11, Timestamp.from(now));
                    ps.executeUpdate();
                }
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to register schedule " + schedule.name(), e);
        }
        wake();
    }

    /**
     * Deletes any schedules in {@code varde.schedule} whose name is NOT in {@code activeScheduleNames} (M-7).
     * Useful when opting into code-as-source-of-truth reconciliation.
     */
    public int pruneExcept(Collection<String> activeScheduleNames) {
        Objects.requireNonNull(activeScheduleNames, "activeScheduleNames");
        try (Connection conn = dataSource.getConnection()) {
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
        } catch (SQLException e) {
            throw new VardeException("Failed to prune schedules", e);
        }
    }

    public void pause(String name) {
        try (Connection conn = dataSource.getConnection()) {
            Instant now = protocol.dbNow(conn);
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.schedule SET paused = true, updated_at = ? WHERE name = ?")) {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setString(2, name);
                ps.executeUpdate();
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to pause schedule " + name, e);
        }
    }

    /**
     * Resumes a paused schedule from now on. Times that passed while it was paused are skipped: it fires next at its
     * next regular time, and a fixed rate stays on the grid it had. Does nothing to a schedule that is not paused.
     */
    public void resume(String name) {
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                resume(conn, name);
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to resume schedule " + name, e);
        }
        wake();
    }

    private void resume(Connection conn, String name) throws SQLException {
        Instant now = protocol.dbNow(conn);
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
                    return;
                }
                nextFire = rs.getTimestamp(4).toInstant();
                if (!nextFire.isAfter(now)) {
                    Timestamp phase = rs.getTimestamp(5);
                    try {
                        nextFire = computeNextFire(rs.getString(1), intervalOrNull(rs, 2), rs.getString(3), now,
                            phase != null ? phase.toInstant() : nextFire);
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
            upd.executeUpdate();
        }
    }

    public void delete(String name) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("DELETE FROM varde.schedule WHERE name = ?")) {
            ps.setString(1, name);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new VardeException("Failed to delete schedule " + name, e);
        }
    }

    /**
     * Executes one immediate fire pass synchronously (useful in tests after advancing clock).
     * Each row runs under its own JDBC {@link Savepoint} so one invalid or failing schedule
     * backs off and never blocks healthy sibling schedules (M-5).
     */
    public int fireDueOnce() {
        return fireDue().fired();
    }

    /** What one pass did: {@code due} rows were claimed and {@code fired} of them pushed a task. */
    private record Pass(int due, int fired) {}

    private Pass fireDue() {
        fireLock.lock();
        try {
            return fireDueLocked();
        } finally {
            fireLock.unlock();
        }
    }

    private Pass fireDueLocked() {
        int due = 0;
        int fired = 0;
        Set<String> firedTopics = new LinkedHashSet<>();
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                Instant now = protocol.dbNow(conn);
                // Ids of topics whose row fired in this pass: a rolled-back row may have created its topic, and an
                // id kept between passes could belong to a topic that was deleted since.
                Map<String, Integer> topicIds = new HashMap<>();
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
                       SET phase_at = COALESCE(phase_at, NULLIF(next_fire_at, ?)), next_fire_at = ?, updated_at = ?
                     WHERE name = ?
                    """)) {
                    sel.setTimestamp(1, Timestamp.from(now));
                    sel.setInt(2, FIRE_LIMIT);
                    try (ResultSet rs = sel.executeQuery()) {
                        while (rs.next()) {
                            due++;
                            String name = rs.getString(1);
                            Savepoint sp = conn.setSavepoint();
                            try {
                                String topicName = rs.getString(2);
                                String cronExpr = rs.getString(4);
                                Duration interval = intervalOrNull(rs, 5);
                                String zone = rs.getString(6);
                                Instant dueAt = rs.getTimestamp(10).toInstant();
                                Timestamp phase = rs.getTimestamp(11);
                                if (dueAt.equals(REALIGN)) {
                                    Instant resumedAt = rs.getTimestamp(12).toInstant();
                                    dueAt = computeNextFire(cronExpr, interval, zone, resumedAt, null);
                                    if (dueAt.isAfter(now)) {
                                        realignUpd.setTimestamp(1, Timestamp.from(dueAt));
                                        realignUpd.setTimestamp(2, Timestamp.from(now));
                                        realignUpd.setString(3, name);
                                        realignUpd.executeUpdate();
                                        conn.releaseSavepoint(sp);
                                        continue;
                                    }
                                }
                                Instant nextFire = computeNextFire(cronExpr, interval, zone, now,
                                    phase != null ? phase.toInstant() : dueAt);

                                // Enqueue pre-encoded bytes atomically via coalescing push
                                Integer knownId = topicIds.get(topicName);
                                int topicId = knownId != null ? knownId : protocol.getOrCreateTopic(conn, topicName);
                                String headersJson = rs.getString(9);
                                protocol.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                                    rs.getString(3),
                                    rs.getString(7),
                                    rs.getBytes(8),
                                    headersJson != null ? headersJson : "{}",
                                    "{}",
                                    true,
                                    (short) 0,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null
                                )));

                                firedUpd.setTimestamp(1, Timestamp.from(now));
                                firedUpd.setTimestamp(2, Timestamp.from(nextFire));
                                firedUpd.setTimestamp(3, Timestamp.from(now));
                                firedUpd.setString(4, name);
                                firedUpd.executeUpdate();
                                conn.releaseSavepoint(sp);
                                topicIds.put(topicName, topicId);
                                firedTopics.add(topicName);
                                fired++;
                            } catch (Throwable rowErr) {
                                if (rowErr instanceof VirtualMachineError && !(rowErr instanceof StackOverflowError)) {
                                    throw rowErr;
                                }
                                log.warn("Failed to fire schedule '{}' (backing off {}s): {}",
                                    name, ERROR_BACKOFF.toSeconds(), rowErr.getMessage());
                                conn.rollback(sp);
                                conn.releaseSavepoint(sp);
                                // The retry time is not on the schedule's grid, so remember the slot it was due in
                                backoffUpd.setTimestamp(1, Timestamp.from(REALIGN));
                                backoffUpd.setTimestamp(2, Timestamp.from(now.plus(ERROR_BACKOFF)));
                                backoffUpd.setTimestamp(3, Timestamp.from(now));
                                backoffUpd.setString(4, name);
                                backoffUpd.executeUpdate();
                            }
                        }
                    }
                }
                conn.commit();
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to fire due recurring schedules", e);
        }
        if (!firedTopics.isEmpty() && varde instanceof VardeEngine engine) {
            for (String topic : firedTopics) {
                engine.announceReady(topic);
            }
        }
        return new Pass(due, fired);
    }

    /**
     * Test hook: clears {@code last_fired_at} and recomputes every schedule's {@code next_fire_at}
     * from the current (possibly simulated) DB clock, as if each schedule had just been registered.
     * Used to reset recurring state between tests after the simulated clock has moved.
     */
    public int resetScheduleState() {
        int updated = 0;
        fireLock.lock();
        try {
            try (Connection conn = dataSource.getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    Instant now = protocol.dbNow(conn);
                    try (PreparedStatement sel = conn.prepareStatement(
                             "SELECT name, cron_expr, interval_ms, zone_id FROM varde.schedule FOR UPDATE");
                         PreparedStatement upd = conn.prepareStatement(
                             "UPDATE varde.schedule SET last_fired_at = NULL, next_fire_at = ?, phase_at = NULL, updated_at = ? WHERE name = ?");
                         ResultSet rs = sel.executeQuery()) {
                        while (rs.next()) {
                            Instant nextFire =
                                computeNextFire(rs.getString(2), intervalOrNull(rs, 3), rs.getString(4), now, null);
                            upd.setTimestamp(1, Timestamp.from(nextFire));
                            upd.setTimestamp(2, Timestamp.from(now));
                            upd.setString(3, rs.getString(1));
                            updated += upd.executeUpdate();
                        }
                    }
                    conn.commit();
                } catch (Throwable t) {
                    rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    if (!conn.isClosed()) {
                        conn.setAutoCommit(prevAuto);
                    }
                }
            } catch (SQLException e) {
                throw new VardeException("Failed to reset recurring schedule state", e);
            }
        } finally {
            fireLock.unlock();
        }
        wake();
        return updated;
    }

    public void wake() {
        wakeEpoch.incrementAndGet();
        wakeLock.lock();
        try {
            wakeCond.signalAll();
        } finally {
            wakeLock.unlock();
        }
    }

    /** M-6: Gracefully stops the scheduler loop without interrupting active JDBC socket I/O unless join times out. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        wake();
        Thread t = loopThread;
        if (t != null) {
            try {
                t.join(SHUTDOWN_JOIN_TIMEOUT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (t.isAlive()) {
                t.interrupt();
                try {
                    t.join(Duration.ofSeconds(1));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void runLoop() {
        int contendedPasses = 0;
        while (!closed.get()) {
            // Read the wake epoch BEFORE querying so a register()/resume() racing with this pass cannot be missed.
            long seen = wakeEpoch.get();
            long sleepMs = MAX_SLEEP_MS;
            try {
                Pass pass = fireDue();
                if (pass.due() >= FIRE_LIMIT) {
                    continue;
                }
                Long untilNext = millisUntilNextFire();
                // Due, yet this pass got nothing: another node has the row locked and is firing it
                boolean contended = untilNext != null && untilNext <= 0 && pass.due() == 0;
                contendedPasses = contended ? contendedPasses + 1 : 0;
                if (contended) {
                    sleepMs = contendedSleepMs(contendedPasses, ThreadLocalRandom.current().nextDouble());
                } else if (untilNext != null) {
                    // One more, because the fraction was cut off: waking early would find nothing due
                    sleepMs = Math.clamp(untilNext + 1, MIN_SLEEP_MS, MAX_SLEEP_MS);
                }
            } catch (RuntimeException e) {
                if (!closed.get()) {
                    log.warn("Recurring scheduler cycle failed: {}", e.getMessage());
                    sleepMs = 1_000L;
                }
            }

            long remaining = TimeUnit.MILLISECONDS.toNanos(sleepMs);
            wakeLock.lock();
            try {
                while (remaining > 0 && wakeEpoch.get() == seen && !closed.get()) {
                    remaining = wakeCond.awaitNanos(remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                wakeLock.unlock();
            }
        }
    }

    /**
     * How long to wait after the {@code passes}th pass in a row that found due schedules held by another node:
     * doubling from 50 ms to 1 s, with {@code random} (0 to 1) taking off up to half so nodes do not move in step.
     */
    static long contendedSleepMs(int passes, double random) {
        long full = Math.min(MAX_CONTENDED_SLEEP_MS, MIN_SLEEP_MS << Math.clamp(passes - 1, 0, 10));
        return Math.max(MIN_SLEEP_MS, Math.round(full * (1.0 - random / 2)));
    }

    /** Milliseconds until the next schedule is due (zero or less if it already is), or null when there is none. */
    private @Nullable Long millisUntilNextFire() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT min(next_fire_at), clock_timestamp() FROM varde.schedule WHERE NOT paused");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            Timestamp next = rs.getTimestamp(1);
            if (next == null) {
                return null;
            }
            Duration offset = clockOffset.get();
            Instant now = rs.getTimestamp(2).toInstant().plus(offset != null ? offset : Duration.ZERO);
            return Duration.between(now, next.toInstant()).toMillis();
        } catch (SQLException e) {
            throw new VardeException("Failed to query next_fire_at", e);
        }
    }

    private static @Nullable Duration intervalOrNull(ResultSet rs, int column) throws SQLException {
        long intervalMs = rs.getLong(column);
        return rs.wasNull() ? null : Duration.ofMillis(intervalMs);
    }

    private static Instant computeNextFire(
        @Nullable String cronExpr,
        @Nullable Duration interval,
        String zone,
        Instant now,
        @Nullable Instant previousNextFire
    ) {
        return computeNextFire(cronExpr != null ? CronExpression.parse(cronExpr) : null, interval, ZoneId.of(zone),
            now, previousNextFire);
    }

    private static Instant computeNextFire(
        @Nullable CronExpression cron,
        @Nullable Duration interval,
        ZoneId zone,
        Instant now,
        @Nullable Instant previousNextFire
    ) {
        if (cron != null) {
            return cron.nextAfter(now, zone);
        }
        if (interval != null) {
            long intervalMs = interval.toMillis();
            if (intervalMs <= 0) {
                throw new IllegalArgumentException("interval must be >= 1 millisecond");
            }
            // Drift-free fixed-rate advancement from previousNextFire when available
            if (previousNextFire != null && !previousNextFire.isAfter(now)) {
                long elapsedMs = Duration.between(previousNextFire, now).toMillis();
                long steps = (elapsedMs / intervalMs) + 1;
                return previousNextFire.plusMillis(Math.multiplyExact(steps, intervalMs));
            }
            return now.plusMillis(intervalMs);
        }
        throw new IllegalStateException("Schedule has neither cron nor interval");
    }

    private static String encodeHeadersJson(Map<String, String> headers) {
        if (headers.isEmpty()) {
            return "{}";
        }
        StringBuilder sb = new StringBuilder(64);
        sb.append('{');
        boolean first = true;
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            appendJsonString(sb, entry.getKey());
            sb.append(':');
            appendJsonString(sb, entry.getValue());
        }
        sb.append('}');
        return sb.toString();
    }

    private static void appendJsonString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\0' -> throw new IllegalArgumentException("Header keys and values must not contain NUL characters");
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }

    private static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            if (!conn.isClosed()) {
                conn.rollback();
            }
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    @SuppressWarnings("unchecked")
    private <T> PayloadCodec<T> resolveCodec(TypeRef<T> typeRef) {
        PayloadCodec<?> codec = codecs.codecFor(typeRef);
        if (codec == null) {
            throw new VardeException("No PayloadCodec registered for " + typeRef);
        }
        return (PayloadCodec<T>) codec;
    }

    private static String loadResource() {
        try (InputStream in = VardeScheduler.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new VardeException("Missing SQL resource: " + SCHEMA_RESOURCE);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read recurring SQL resource", e);
        }
    }
}
