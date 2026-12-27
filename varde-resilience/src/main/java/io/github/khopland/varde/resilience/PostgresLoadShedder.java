package io.github.khopland.varde.resilience;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import javax.sql.DataSource;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Monitors Postgres pressure (dead tuples / vacuum lag on {@code varde.run_queue}, active connections, WAL replay lag,
 * and local HikariCP pool saturation) and automatically sheds load from lower-priority {@link Ordering#FIFO} topics to
 * protect critical {@link Ordering#SINGULAR} lanes.
 *
 * <pre>{@code
 * PostgresLoadShedder shedder = PostgresLoadShedder.builder()
 *     .pollInterval(Duration.ofSeconds(5))
 *     .deadTuples(50_000, 200_000)
 *     .connectionUtilization(0.75, 0.90)
 *     .protect(PaymentHandler.class)
 *     .build();
 * }</pre>
 *
 * <p>Protected topics ({@link Ordering#SINGULAR} by default, plus any topic named via {@link Builder#protect}) receive
 * no {@link ClaimGate} at all (zero overhead). Sheddable topics check a single volatile field on {@code beforeClaim}
 * (zero SQL on the hot path). At {@link PressureLevel#ELEVATED} they claim one task at a time, and wait a moment before they
 * fill their last free slot. At {@link PressureLevel#CRITICAL}, {@code FIFO} topics claim nothing.
 */
public final class PostgresLoadShedder implements TopicExtension {

    /** Current Postgres load pressure tier. */
    public enum PressureLevel {
        NORMAL(0),
        ELEVATED(1),
        CRITICAL(2);

        final int severity;

        PressureLevel(int severity) {
            this.severity = severity;
        }
    }

    /** Point-in-time Postgres and local connection-pool telemetry snapshot. */
    public record PressureSnapshot(
        Instant capturedAt,
        long deadTuples,
        long liveTuples,
        int activeQueries,
        int lockWaiters,
        int totalConnections,
        int maxConnections,
        long maxReplayLagBytes,
        double poolUtilization,
        int poolAwaitingThreads,
        boolean walLagAvailable
    ) {
        public double connectionUtilization() {
            return maxConnections > 0 ? (double) totalConnections / maxConnections : 0.0;
        }
    }

    /** Called when the pressure level changes after hysteresis. */
    @FunctionalInterface
    public interface LevelChangeListener {
        void onLevelChange(PressureLevel from, PressureLevel to, PressureSnapshot snapshot);
    }

    /** Custom probe hook (primarily for deterministic testing without altering Postgres stats). */
    @FunctionalInterface
    public interface Probe {
        PressureSnapshot sample(Instant now) throws SQLException;
    }

    private static final Logger log = LoggerFactory.getLogger(PostgresLoadShedder.class);
    private static final String FULL_PROBE_SQL = ExtensionJdbc.loadSqlResource(PostgresLoadShedder.class, "sql/pg_load_probe.sql");
    private static final String BASIC_PROBE_SQL = ExtensionJdbc.loadSqlResource(PostgresLoadShedder.class, "sql/pg_load_probe_basic.sql");
    private static final int PROBE_TIMEOUT_SECONDS = 2;
    private static final Set<String> TRANSIENT_STATES = Set.of("08", "40", "53", "57", "58");

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final Set<String> protectedTopics;
    private final Set<String> sheddableTopics;
    private final Duration pollInterval;
    private final long deadTuplesElevated;
    private final long deadTuplesCritical;
    private final double connUtilElevated;
    private final double connUtilCritical;
    private final long replayLagElevated;
    private final long replayLagCritical;
    private final double poolUtilElevated;
    private final double poolUtilCritical;
    private final Duration elevatedDefer;
    private final Duration criticalDefer;
    private final int escalateSamples;
    private final int deescalateSamples;
    private final @Nullable LevelChangeListener listener;
    private final @Nullable Probe customProbe;

    private final AtomicBoolean running = new AtomicBoolean();
    private volatile @Nullable ExtensionContext context;
    private volatile InstantSource clock = InstantSource.system();
    private volatile PressureLevel level = PressureLevel.NORMAL;
    private volatile @Nullable PressureSnapshot lastSnapshot;
    private volatile Set<String> gatedTopics = Set.of();
    private volatile boolean useBasicProbe;
    private volatile boolean probeFailing;
    private volatile @Nullable Thread poller;
    private int consecutiveAbove;
    private int consecutiveBelow;

    private PostgresLoadShedder(Builder builder) {
        this.name = builder.nameOrDefault();
        this.appliesTo = builder.appliesTo;
        this.protectedTopics = Set.copyOf(builder.protectedTopics);
        this.sheddableTopics = Set.copyOf(builder.sheddableTopics);
        this.pollInterval = builder.pollInterval;
        this.deadTuplesElevated = builder.deadTuplesElevated;
        this.deadTuplesCritical = builder.deadTuplesCritical;
        this.connUtilElevated = builder.connUtilElevated;
        this.connUtilCritical = builder.connUtilCritical;
        this.replayLagElevated = builder.replayLagElevated;
        this.replayLagCritical = builder.replayLagCritical;
        this.poolUtilElevated = builder.poolUtilElevated;
        this.poolUtilCritical = builder.poolUtilCritical;
        this.elevatedDefer = builder.elevatedDefer;
        this.criticalDefer = builder.criticalDefer;
        this.escalateSamples = builder.escalateSamples;
        this.deescalateSamples = builder.deescalateSamples;
        this.listener = builder.listener;
        this.customProbe = builder.customProbe;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    /** Current load-shedding pressure level. */
    public PressureLevel level() {
        return level;
    }

    /** Most recent telemetry snapshot, or {@code null} before the first probe. */
    public @Nullable PressureSnapshot lastSnapshot() {
        return lastSnapshot;
    }

    private boolean isProtected(String topic, TopicOptions options) {
        if (protectedTopics.contains(topic)) {
            return true;
        }
        if (sheddableTopics.contains(topic)) {
            return false;
        }
        return options.ordering() == Ordering.SINGULAR;
    }

    @Override
    public void onStart(ExtensionContext context) {
        this.context = context;
        this.clock = context.clock();
        Set<String> gated = new LinkedHashSet<>();
        context.workerTopics().forEach((topic, opts) -> {
            if (appliesTo(topic, opts) && !isProtected(topic, opts)) {
                gated.add(topic);
            }
        });
        this.gatedTopics = Set.copyOf(gated);
        if (running.compareAndSet(false, true)) {
            poller = Thread.ofVirtual().name("varde-load-shedder-" + name).start(this::pollLoop);
        }
    }

    @Override
    public void onClose() {
        running.set(false);
        Thread t = poller;
        if (t != null) {
            t.interrupt();
        }
    }

    @Override
    public @Nullable ClaimGate claimGate(String topic, TopicOptions options) {
        if (isProtected(topic, options)) {
            return null; // zero overhead on protected / SINGULAR lanes
        }
        boolean fair = options.ordering() == Ordering.FAIR && !sheddableTopics.contains(topic);
        AtomicReference<Instant> lastAllowed = new AtomicReference<>(Instant.MIN);
        return maxTasks -> {
            PressureLevel current = level;
            if (current == PressureLevel.NORMAL) {
                return ClaimGate.ClaimPermit.allow(maxTasks);
            }
            if (fair) {
                return current == PressureLevel.CRITICAL
                    ? ClaimGate.ClaimPermit.allow(1)
                    : ClaimGate.ClaimPermit.allow(maxTasks);
            }
            // FIFO / explicitly sheddable topic
            if (current == PressureLevel.ELEVATED) {
                // The last free slot waits a while, but not for good: a topic may have no more than one
                Instant now = clock.instant();
                Instant last = lastAllowed.get();
                Duration since = last.equals(Instant.MIN) || last.isAfter(now) ? elevatedDefer : Duration.between(last, now);
                if (maxTasks == 1 && since.compareTo(elevatedDefer) < 0) {
                    return ClaimGate.ClaimPermit.defer(elevatedDefer.minus(since));
                }
                lastAllowed.set(now);
                return ClaimGate.ClaimPermit.allow(1);
            }
            return ClaimGate.ClaimPermit.defer(criticalDefer);
        };
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("level", level.name());
        out.put("gatedTopics", String.join(", ", gatedTopics.stream().sorted().toList()));
        out.put("walLagAvailable", Boolean.toString(!useBasicProbe));
        PressureSnapshot snap = lastSnapshot;
        if (snap != null) {
            out.put("deadTuples", Long.toString(snap.deadTuples()));
            out.put("connections", snap.totalConnections() + "/" + snap.maxConnections());
            out.put("maxReplayLagBytes", Long.toString(snap.maxReplayLagBytes()));
            out.put("poolUtilization", String.format(java.util.Locale.ROOT, "%.2f", snap.poolUtilization()));
        }
        return out;
    }

    /** Executes one telemetry probe and updates the hysteresis state machine (also usable in tests). */
    public synchronized PressureLevel probeOnce() {
        ExtensionContext ctx = context;
        if (ctx == null) {
            return level;
        }
        try {
            PressureSnapshot snap = customProbe != null
                ? customProbe.sample(clock.instant())
                : samplePostgres(ctx.dataSource(), clock.instant());
            lastSnapshot = snap;
            if (probeFailing) {
                probeFailing = false;
                log.info("PostgresLoadShedder '{}' telemetry probe recovered", name);
            }
            applySample(snap);
        } catch (SQLException | RuntimeException e) {
            if (!probeFailing) {
                probeFailing = true;
                log.warn("PostgresLoadShedder '{}' telemetry probe failed: {}", name, e.toString());
            }
        }
        return level;
    }

    private void pollLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            probeOnce();
            try {
                Thread.sleep(pollInterval);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void applySample(PressureSnapshot snap) {
        PressureLevel raw = classify(snap, 1.0);
        PressureLevel current = level;
        if (raw.severity > current.severity) {
            consecutiveBelow = 0;
            consecutiveAbove++;
            if (consecutiveAbove >= escalateSamples) {
                consecutiveAbove = 0;
                transition(current, raw, snap);
            }
        } else if (raw.severity < current.severity) {
            consecutiveAbove = 0;
            // Require metrics to drop below 70% of threshold before de-escalating to prevent flapping
            PressureLevel relaxed = classify(snap, 0.7);
            if (relaxed.severity < current.severity) {
                consecutiveBelow++;
                if (consecutiveBelow >= deescalateSamples) {
                    consecutiveBelow = 0;
                    PressureLevel target = current == PressureLevel.CRITICAL && relaxed == PressureLevel.ELEVATED
                        ? PressureLevel.ELEVATED : PressureLevel.NORMAL;
                    transition(current, target, snap);
                }
            } else {
                consecutiveBelow = 0;
            }
        } else {
            consecutiveAbove = 0;
            consecutiveBelow = 0;
        }
    }

    private void transition(PressureLevel from, PressureLevel to, PressureSnapshot snap) {
        level = to;
        log.info("PostgresLoadShedder '{}' pressure {} -> {} (deadTuples={}, conn={}/{}, replayLagBytes={}, poolUtil={})",
            name, from, to, snap.deadTuples(), snap.totalConnections(), snap.maxConnections(),
            snap.maxReplayLagBytes(), String.format(java.util.Locale.ROOT, "%.2f", snap.poolUtilization()));
        ExtensionContext ctx = context;
        if (to == PressureLevel.NORMAL && ctx != null) {
            for (String topic : gatedTopics) {
                ctx.wakeTopic(topic);
            }
        }
        LevelChangeListener cb = listener;
        if (cb != null) {
            try {
                cb.onLevelChange(from, to, snap);
            } catch (RuntimeException e) {
                log.warn("PostgresLoadShedder '{}' listener failed: {}", name, e.toString());
            }
        }
    }

    private PressureLevel classify(PressureSnapshot snap, double factor) {
        double connUtil = snap.connectionUtilization();
        if (snap.deadTuples() >= (long) (deadTuplesCritical * factor)
            || connUtil >= connUtilCritical * factor
            || (snap.walLagAvailable() && snap.maxReplayLagBytes() >= (long) (replayLagCritical * factor))
            || snap.poolUtilization() >= poolUtilCritical * factor) {
            return PressureLevel.CRITICAL;
        }
        if (snap.deadTuples() >= (long) (deadTuplesElevated * factor)
            || connUtil >= connUtilElevated * factor
            || (snap.walLagAvailable() && snap.maxReplayLagBytes() >= (long) (replayLagElevated * factor))
            || snap.poolUtilization() >= poolUtilElevated * factor
            || snap.poolAwaitingThreads() > 0) {
            return PressureLevel.ELEVATED;
        }
        return PressureLevel.NORMAL;
    }

    private PressureSnapshot samplePostgres(DataSource ds, Instant now) throws SQLException {
        PoolMetrics pool = PoolMetrics.of(ds);
        if (!useBasicProbe) {
            try {
                return queryProbe(ds, FULL_PROBE_SQL, now, pool, true);
            } catch (SQLException e) {
                if (isTransient(e)) {
                    throw e; // says nothing about what this user or this Postgres can't do
                }
                useBasicProbe = true;
                log.info("PostgresLoadShedder '{}' falling back to basic probe without WAL lag (grant pg_monitor for WAL telemetry): {}",
                    name, e.getMessage());
            }
        }
        return queryProbe(ds, BASIC_PROBE_SQL, now, pool, false);
    }

    /** No connection, too few resources, a timeout or a shutdown, or no answer from the database at all. */
    private static boolean isTransient(SQLException e) {
        String state = e.getSQLState();
        return state == null || TRANSIENT_STATES.stream().anyMatch(state::startsWith);
    }

    private static PressureSnapshot queryProbe(
        DataSource ds, String sql, Instant now, PoolMetrics pool, boolean walAvailable
    ) throws SQLException {
        return ExtensionJdbc.inAutoCommit(ds, conn -> {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setQueryTimeout(PROBE_TIMEOUT_SECONDS);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return new PressureSnapshot(now, 0, 0, 0, 0, 0, 1, 0, pool.utilization, pool.awaiting, walAvailable);
                    }
                    return new PressureSnapshot(
                        now,
                        rs.getLong("dead_tuples"),
                        rs.getLong("live_tuples"),
                        rs.getInt("active_queries"),
                        rs.getInt("lock_waiters"),
                        rs.getInt("total_connections"),
                        rs.getInt("max_connections"),
                        rs.getLong("max_replay_lag_bytes"),
                        pool.utilization,
                        pool.awaiting,
                        walAvailable
                    );
                }
            }
        });
    }

    private record PoolMetrics(double utilization, int awaiting) {
        static PoolMetrics of(DataSource dataSource) {
            return ExtensionJdbc.poolUse(dataSource)
                .map(use -> new PoolMetrics((double) use.active() / use.most(), Math.toIntExact(use.waiting())))
                .orElseGet(() -> new PoolMetrics(0.0, 0));
        }
    }

    public static final class Builder extends ExtensionBuilder<Builder> {
        private final Set<String> protectedTopics = new LinkedHashSet<>();
        private final Set<String> sheddableTopics = new LinkedHashSet<>();
        private Duration pollInterval = Duration.ofSeconds(5);
        private long deadTuplesElevated = 50_000;
        private long deadTuplesCritical = 200_000;
        private double connUtilElevated = 0.75;
        private double connUtilCritical = 0.90;
        private long replayLagElevated = 64L * 1024 * 1024;
        private long replayLagCritical = 256L * 1024 * 1024;
        private double poolUtilElevated = 0.80;
        private double poolUtilCritical = 0.95;
        private Duration elevatedDefer = Duration.ofMillis(250);
        private Duration criticalDefer = Duration.ofSeconds(2);
        private int escalateSamples = 2;
        private int deescalateSamples = 3;
        private @Nullable LevelChangeListener listener;
        private @Nullable Probe customProbe;

        private Builder() {
            super("postgres-load-shedder");
        }

        @Override
        Builder self() {
            return this;
        }

        /** Protects these topics from ever being shed (all {@link Ordering#SINGULAR} topics are protected by default). */
        @SafeVarargs
        public final Builder protect(Class<? extends TopicSpec<?>>... topics) {
            for (Class<? extends TopicSpec<?>> t : Objects.requireNonNull(topics, "topics")) {
                protectedTopics.add(SpecResolver.topicName(Objects.requireNonNull(t, "topic")));
            }
            return this;
        }

        /** Protects topics by name. */
        public Builder protectNames(String... names) {
            for (String n : Objects.requireNonNull(names, "names")) {
                protectedTopics.add(Objects.requireNonNull(n, "name"));
            }
            return this;
        }

        /** Explicitly marks topics as sheddable (even if they are {@link Ordering#SINGULAR} or {@link Ordering#FAIR}). */
        @SafeVarargs
        public final Builder sheddable(Class<? extends TopicSpec<?>>... topics) {
            for (Class<? extends TopicSpec<?>> t : Objects.requireNonNull(topics, "topics")) {
                sheddableTopics.add(SpecResolver.topicName(Objects.requireNonNull(t, "topic")));
            }
            return this;
        }

        public Builder pollInterval(Duration pollInterval) {
            this.pollInterval = positive(pollInterval, "pollInterval");
            return this;
        }

        public Builder deadTuples(long elevated, long critical) {
            if (elevated < 1 || critical < elevated) {
                throw new IllegalArgumentException("deadTuples must satisfy 1 <= elevated <= critical");
            }
            this.deadTuplesElevated = elevated;
            this.deadTuplesCritical = critical;
            return this;
        }

        public Builder connectionUtilization(double elevated, double critical) {
            if (elevated <= 0.0 || critical > 1.0 || critical < elevated) {
                throw new IllegalArgumentException("connectionUtilization must satisfy 0 < elevated <= critical <= 1");
            }
            this.connUtilElevated = elevated;
            this.connUtilCritical = critical;
            return this;
        }

        public Builder replicationLagBytes(long elevated, long critical) {
            if (elevated < 1 || critical < elevated) {
                throw new IllegalArgumentException("replicationLagBytes must satisfy 1 <= elevated <= critical");
            }
            this.replayLagElevated = elevated;
            this.replayLagCritical = critical;
            return this;
        }

        public Builder poolUtilization(double elevated, double critical) {
            if (elevated <= 0.0 || critical > 1.0 || critical < elevated) {
                throw new IllegalArgumentException("poolUtilization must satisfy 0 < elevated <= critical <= 1");
            }
            this.poolUtilElevated = elevated;
            this.poolUtilCritical = critical;
            return this;
        }

        public Builder deferDurations(Duration elevated, Duration critical) {
            this.elevatedDefer = positive(elevated, "elevated");
            this.criticalDefer = positive(critical, "critical");
            return this;
        }

        public Builder hysteresis(int escalateSamples, int deescalateSamples) {
            this.escalateSamples = atLeastOne(escalateSamples, "escalateSamples");
            this.deescalateSamples = atLeastOne(deescalateSamples, "deescalateSamples");
            return this;
        }

        public Builder onLevelChange(LevelChangeListener listener) {
            this.listener = Objects.requireNonNull(listener, "listener");
            return this;
        }

        /** Overrides the default Postgres telemetry probe (primarily for deterministic tests). */
        public Builder probe(Probe probe) {
            this.customProbe = Objects.requireNonNull(probe, "probe");
            return this;
        }

        public PostgresLoadShedder build() {
            return new PostgresLoadShedder(this);
        }
    }
}
