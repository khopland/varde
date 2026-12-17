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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
    private static final Duration SHUTDOWN_JOIN_TIMEOUT = Duration.ofSeconds(5);

    private final DataSource dataSource;
    private final Varde varde;
    private final PayloadCodecs codecs;
    private final PostgresProtocol protocol;
    private final boolean migrateSchema;

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ReentrantLock fireLock = new ReentrantLock();
    private final ReentrantLock wakeLock = new ReentrantLock();
    private final Condition wakeCond = wakeLock.newCondition();
    private final AtomicLong wakeEpoch = new AtomicLong();
    private @Nullable Thread loopThread;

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
        this.protocol = PostgresProtocol.create(Objects.requireNonNull(clockOffsetSupplier, "clockOffsetSupplier"));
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
        setPaused(name, true);
    }

    public void resume(String name) {
        setPaused(name, false);
        wake();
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
        fireLock.lock();
        try {
            return fireDueOnceLocked();
        } finally {
            fireLock.unlock();
        }
    }

    private int fireDueOnceLocked() {
        int fired = 0;
        Set<String> firedTopics = new LinkedHashSet<>();
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                Instant now = protocol.dbNow(conn);
                try (PreparedStatement sel = conn.prepareStatement("""
                    SELECT name, topic_name, identifier, cron_expr, interval_ms, zone_id,
                           content_type, payload, headers::text, next_fire_at
                    FROM varde.schedule
                    WHERE NOT paused AND next_fire_at <= ?
                    ORDER BY next_fire_at ASC
                    LIMIT 50
                    FOR UPDATE SKIP LOCKED
                    """)) {
                    sel.setTimestamp(1, Timestamp.from(now));
                    try (ResultSet rs = sel.executeQuery()) {
                    while (rs.next()) {
                        String name = rs.getString(1);
                        String topicName = rs.getString(2);
                        String identifier = rs.getString(3);
                        String cronExpr = rs.getString(4);
                        long intervalMs = rs.getLong(5);
                        boolean hasInterval = !rs.wasNull();
                        String zoneStr = rs.getString(6);
                        String contentType = rs.getString(7);
                        byte[] payload = rs.getBytes(8);
                        String headersJson = rs.getString(9);
                        Timestamp prevTs = rs.getTimestamp(10);
                        Instant prevFire = prevTs != null ? prevTs.toInstant() : null;

                        Savepoint sp = conn.setSavepoint();
                        try {
                            ZoneId zone = ZoneId.of(zoneStr);
                            Instant nextFire = computeNextFire(
                                cronExpr != null ? CronExpression.parse(cronExpr) : null,
                                hasInterval ? Duration.ofMillis(intervalMs) : null,
                                zone,
                                now,
                                prevFire
                            );

                            // Enqueue pre-encoded bytes atomically via coalescing push
                            short topicId = protocol.getOrCreateTopic(conn, topicName);
                            protocol.pushBatch(conn, topicId, List.of(new PostgresProtocol.EncodedPush(
                                identifier,
                                contentType,
                                payload,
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

                            try (PreparedStatement upd = conn.prepareStatement(
                                "UPDATE varde.schedule SET last_fired_at = ?, next_fire_at = ?, updated_at = ? WHERE name = ?")) {
                                upd.setTimestamp(1, Timestamp.from(now));
                                upd.setTimestamp(2, Timestamp.from(nextFire));
                                upd.setTimestamp(3, Timestamp.from(now));
                                upd.setString(4, name);
                                upd.executeUpdate();
                            }
                            conn.releaseSavepoint(sp);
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
                            try (PreparedStatement backoffUpd = conn.prepareStatement(
                                "UPDATE varde.schedule SET next_fire_at = ?, updated_at = ? WHERE name = ?")) {
                                backoffUpd.setTimestamp(1, Timestamp.from(now.plus(ERROR_BACKOFF)));
                                backoffUpd.setTimestamp(2, Timestamp.from(now));
                                backoffUpd.setString(3, name);
                                backoffUpd.executeUpdate();
                            }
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
        return fired;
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
                             "UPDATE varde.schedule SET last_fired_at = NULL, next_fire_at = ?, updated_at = ? WHERE name = ?");
                         ResultSet rs = sel.executeQuery()) {
                        while (rs.next()) {
                            String cronExpr = rs.getString(2);
                            long intervalMs = rs.getLong(3);
                            boolean hasInterval = !rs.wasNull();
                            Instant nextFire = computeNextFire(
                                cronExpr != null ? CronExpression.parse(cronExpr) : null,
                                hasInterval ? Duration.ofMillis(intervalMs) : null,
                                ZoneId.of(rs.getString(4)),
                                now,
                                null
                            );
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
        while (!closed.get()) {
            // Read the wake epoch BEFORE querying so a register()/resume() racing with this pass cannot be missed.
            long seen = wakeEpoch.get();
            long sleepMs = 30_000L;
            try {
                int fired = fireDueOnce();
                if (fired >= 50) {
                    continue;
                }
                Instant nextWake = queryNextFire();
                if (nextWake != null) {
                    Instant now = queryNow();
                    long delta = Duration.between(now, nextWake).toMillis();
                    sleepMs = Math.clamp(delta, 50L, 30_000L);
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

    private void setPaused(String name, boolean paused) {
        try (Connection conn = dataSource.getConnection()) {
            Instant now = protocol.dbNow(conn);
            try (PreparedStatement ps = conn.prepareStatement(
                "UPDATE varde.schedule SET paused = ?, updated_at = ? WHERE name = ?")) {
                ps.setBoolean(1, paused);
                ps.setTimestamp(2, Timestamp.from(now));
                ps.setString(3, name);
                ps.executeUpdate();
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to update paused state for schedule " + name, e);
        }
    }

    private @Nullable Instant queryNextFire() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT min(next_fire_at) FROM varde.schedule WHERE NOT paused");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            Timestamp ts = rs.getTimestamp(1);
            return ts != null ? ts.toInstant() : null;
        } catch (SQLException e) {
            throw new VardeException("Failed to query next_fire_at", e);
        }
    }

    private Instant queryNow() {
        try (Connection conn = dataSource.getConnection()) {
            return protocol.dbNow(conn);
        } catch (SQLException e) {
            throw new VardeException("Failed to query db now", e);
        }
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
