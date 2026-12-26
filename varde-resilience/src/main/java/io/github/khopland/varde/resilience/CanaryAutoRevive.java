package io.github.khopland.varde.resilience;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.ReviveOptions;
import io.github.khopland.varde.VardeAdmin.ReviveResult;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeAdmin.TaskSummary;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Safely auto-revives dead letters using a cluster-coordinated <b>canary probe</b> before ramping:
 *
 * <ol>
 *   <li>When triggered (by a wired {@link CircuitBreaker} closing or by a periodic interval), one node claims a
 *       lease in {@code varde.canary_revive} and revives <b>exactly 1 dead letter</b>.</li>
 *   <li>It observes that canary task across the cluster (even if another node executes it). If the canary fails
 *       or times out, the topic enters exponential cooldown and all remaining dead letters stay untouched.</li>
 *   <li>Only if the canary succeeds does it ramp-revive the remaining dead letters in bounded waves using
 *       rate-limited revive ({@link ReviveOptions#atRate(double)}), doubling the rate up to {@code maxRate}
 *       each healthy wave and aborting immediately if a circuit breaker, load shedder, or coordinated backoff trips.</li>
 * </ol>
 */
public final class CanaryAutoRevive implements TopicExtension {

    /** State of a topic's canary auto-revive lifecycle. */
    public enum State {
        IDLE((short) 0),
        PROBING((short) 1),
        RAMPING((short) 2),
        COOLDOWN((short) 3);

        final short code;

        State(short code) {
            this.code = code;
        }
    }

    /** Outcome of a canary probe + ramp cycle. */
    public enum Outcome { CANARY_PASSED, CANARY_FAILED, RAMP_COMPLETED, RAMP_ABORTED }

    /** Optional observer notified of canary lifecycle events. */
    @FunctionalInterface
    public interface Listener {
        void onEvent(String topic, Outcome outcome, int revivedTotal, @Nullable String detail);
    }

    private static final Logger log = LoggerFactory.getLogger(CanaryAutoRevive.class);
    private static final String CLAIM_SQL = ExtensionJdbc.loadSqlResource(CanaryAutoRevive.class, "sql/canary_claim.sql");
    private static final String UPDATE_SQL = ExtensionJdbc.loadSqlResource(CanaryAutoRevive.class, "sql/canary_update.sql");
    private static final String RELEASE_SQL = ExtensionJdbc.loadSqlResource(CanaryAutoRevive.class, "sql/canary_release.sql");

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final @Nullable CircuitBreaker circuitBreaker;
    private final @Nullable PostgresLoadShedder loadShedder;
    private final @Nullable CoordinatedBackoff coordinatedBackoff;
    private final @Nullable Duration periodicInterval;
    private final double initialRate;
    private final double maxRate;
    private final int waveSize;
    private final Duration probeTimeout;
    private final Duration probePollInterval;
    private final Duration baseCooldown;
    private final Duration maxCooldown;
    private final @Nullable Listener listener;

    private final AtomicBoolean running = new AtomicBoolean();
    private final BlockingQueue<String> triggers = new LinkedBlockingQueue<>();
    private final Map<String, State> localStates = new ConcurrentHashMap<>();
    private volatile @Nullable ExtensionContext context;
    private volatile InstantSource clock = InstantSource.system();
    private volatile Set<String> watchedTopics = Set.of();
    private volatile @Nullable Thread worker;

    private CanaryAutoRevive(Builder builder) {
        this.name = builder.nameOrDefault();
        this.appliesTo = builder.appliesTo;
        this.circuitBreaker = builder.circuitBreaker;
        this.loadShedder = builder.loadShedder;
        this.coordinatedBackoff = builder.coordinatedBackoff;
        this.periodicInterval = builder.periodicInterval;
        this.initialRate = builder.initialRate;
        this.maxRate = builder.maxRate;
        this.waveSize = builder.waveSize;
        this.probeTimeout = builder.probeTimeout;
        this.probePollInterval = builder.probePollInterval;
        this.baseCooldown = builder.baseCooldown;
        this.maxCooldown = builder.maxCooldown;
        this.listener = builder.listener;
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

    /** Current local state of {@code topic}. */
    public State state(String topic) {
        return localStates.getOrDefault(topic, State.IDLE);
    }

    /** Enqueues an immediate canary check for {@code topic}. */
    public void trigger(String topic) {
        if (watchedTopics.contains(topic) && !triggers.contains(topic)) {
            triggers.offer(topic);
        }
    }

    @Override
    public void onStart(ExtensionContext context) {
        this.context = context;
        this.clock = context.clock();
        this.watchedTopics = context.workerTopics().entrySet().stream()
            .filter(e -> appliesTo(e.getKey(), e.getValue()))
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet());

        context.workerTopics().forEach((topic, opts) -> {
            if (watchedTopics.contains(topic) && opts.deadLetterAutoRevive() != null) {
                log.warn("Topic '{}' has both core deadLetterAutoRevive and CanaryAutoRevive '{}'; "
                    + "disable core deadLetterAutoRevive so Housekeeper does not bypass the canary probe", topic, name);
            }
        });

        if (circuitBreaker != null) {
            circuitBreaker.addStateChangeListener((_, topic, from, to) -> {
                if (from == CircuitBreaker.State.HALF_OPEN && to == CircuitBreaker.State.CLOSED) {
                    trigger(topic);
                }
            });
        }

        if (!watchedTopics.isEmpty() && running.compareAndSet(false, true)) {
            worker = Thread.ofVirtual().name("varde-canary-revive-" + name).start(this::runLoop);
        }
    }

    @Override
    public void onClose() {
        running.set(false);
        Thread t = worker;
        if (t != null) {
            t.interrupt();
        }
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        watchedTopics.stream().sorted().forEach(t -> out.put(t, state(t).name()));
        return out;
    }

    private void runLoop() {
        long waitMs = periodicInterval != null ? periodicInterval.toMillis() : 5_000L;
        Instant nextPeriodic = periodicInterval != null ? clock.instant().plus(periodicInterval) : null;
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                String triggered = triggers.poll(Math.min(waitMs, 1_000L), TimeUnit.MILLISECONDS);
                if (triggered != null) {
                    runCycle(triggered);
                }
                if (periodicInterval != null && nextPeriodic != null && !clock.instant().isBefore(nextPeriodic)) {
                    nextPeriodic = clock.instant().plus(periodicInterval);
                    for (String topic : watchedTopics) {
                        if (!running.get()) {
                            break;
                        }
                        runCycle(topic);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (RuntimeException e) {
                log.warn("CanaryAutoRevive '{}' loop error: {}", name, e.toString());
            }
        }
    }

    /** Runs one full canary probe + ramp cycle for {@code topic} if eligible (package-private for tests). */
    void runCycle(String topic) {
        ExtensionContext ctx = context;
        if (ctx == null || !running.get()) {
            return;
        }
        String blocked = guardBlockedReason(topic);
        if (blocked != null) {
            return;
        }
        VardeAdmin admin = ctx.admin().by(name);
        if (admin.topic(topic).stats().deadLetter() == 0) {
            return;
        }

        Integer priorFailures = claimLease(ctx, topic);
        if (priorFailures == null) {
            return; // another node holds the lease or topic is in cooldown
        }

        localStates.put(topic, State.PROBING);
        try {
            List<TaskSummary> sample = admin.preview(SelectorScope.DEAD_LETTER, Selector.builder(topic).limit(1).build());
            if (sample.isEmpty()) {
                releaseLease(ctx, topic, State.IDLE, null, 0);
                return;
            }
            long deadId = sample.getFirst().taskId();
            int revived = admin.tasks(deadId).revive();
            if (revived == 0) {
                releaseLease(ctx, topic, State.IDLE, null, priorFailures);
                return;
            }
            Long canaryCopyId = findRevivedCopyId(admin, deadId);
            if (canaryCopyId == null) {
                releaseLease(ctx, topic, State.IDLE, null, priorFailures);
                return;
            }

            updateLease(ctx, topic, State.PROBING, canaryCopyId, priorFailures, null);
            Boolean passed = awaitCanary(ctx, admin, topic, canaryCopyId, priorFailures);
            if (passed == null) {
                // Cancelled/filtered or shutting down
                releaseLease(ctx, topic, State.IDLE, null, priorFailures);
                return;
            }
            if (!passed) {
                int failures = priorFailures + 1;
                Duration cooldown = computeCooldown(failures);
                Instant until = clock.instant().plus(cooldown);
                log.info("CanaryAutoRevive '{}': canary task #{} on '{}' failed; entering cooldown for {}",
                    name, canaryCopyId, topic, cooldown);
                releaseLease(ctx, topic, State.COOLDOWN, until, failures);
                notifyListener(topic, Outcome.CANARY_FAILED, 1, "canary #" + canaryCopyId + " failed; cooldown " + cooldown);
                return;
            }

            log.info("CanaryAutoRevive '{}': canary task #{} on '{}' succeeded; starting rate-limited ramp",
                name, canaryCopyId, topic);
            notifyListener(topic, Outcome.CANARY_PASSED, 1, "canary #" + canaryCopyId + " succeeded");
            rampRemaining(ctx, admin, topic);
        } catch (RuntimeException e) {
            log.warn("CanaryAutoRevive '{}' cycle on '{}' failed: {}", name, topic, e.toString());
            releaseLease(ctx, topic, State.IDLE, null, priorFailures);
        }
    }

    private @Nullable Boolean awaitCanary(
        ExtensionContext ctx, VardeAdmin admin, String topic, long canaryCopyId, int priorFailures
    ) {
        Instant deadline = clock.instant().plus(probeTimeout);
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            Optional<TaskSummary> found = admin.find(canaryCopyId);
            if (found.isEmpty()) {
                // Retained 0 days and already purged after succeeding
                return Boolean.TRUE;
            }
            TaskSummary task = found.get();
            String st = task.state();
            if ("succeeded".equals(st)) {
                return Boolean.TRUE;
            }
            if ("dead_letter".equals(st) || task.failures() > 0) {
                return Boolean.FALSE;
            }
            if ("cancelled".equals(st) || "filtered".equals(st) || "discarded".equals(st)) {
                return null;
            }
            if (!clock.instant().isBefore(deadline)) {
                return Boolean.FALSE;
            }
            updateLease(ctx, topic, State.PROBING, canaryCopyId, priorFailures, null);
            try {
                Thread.sleep(probePollInterval);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return null;
    }

    private void rampRemaining(ExtensionContext ctx, VardeAdmin admin, String topic) {
        localStates.put(topic, State.RAMPING);
        double rate = initialRate;
        int totalRevived = 1; // including the canary
        Instant nextStartAt = clock.instant();
        Selector waveSelector = Selector.builder(topic).limit(waveSize).build();

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            String blocked = guardBlockedReason(topic);
            if (blocked != null) {
                Instant until = clock.instant().plus(baseCooldown);
                log.info("CanaryAutoRevive '{}': aborting ramp on '{}' after {} revived ({})",
                    name, topic, totalRevived, blocked);
                releaseLease(ctx, topic, State.COOLDOWN, until, 1);
                notifyListener(topic, Outcome.RAMP_ABORTED, totalRevived, blocked);
                return;
            }
            updateLease(ctx, topic, State.RAMPING, null, 0, rate);
            ReviveResult res = admin.tasks(waveSelector).revive(ReviveOptions.atRate(rate).withStartAt(nextStartAt));
            if (res.revived() == 0) {
                releaseLease(ctx, topic, State.IDLE, null, 0);
                notifyListener(topic, Outcome.RAMP_COMPLETED, totalRevived, null);
                return;
            }
            totalRevived += res.revived();
            nextStartAt = res.nextRunAt();
            rate = Math.min(maxRate, rate * 2.0);
        }
        releaseLease(ctx, topic, State.IDLE, null, 0);
    }

    private @Nullable String guardBlockedReason(String topic) {
        if (circuitBreaker != null && circuitBreaker.state(topic) != CircuitBreaker.State.CLOSED) {
            return "circuit breaker is " + circuitBreaker.state(topic);
        }
        if (loadShedder != null && loadShedder.level() == PostgresLoadShedder.PressureLevel.CRITICAL) {
            return "PostgresLoadShedder is CRITICAL";
        }
        if (coordinatedBackoff != null && coordinatedBackoff.isPaused(topic)) {
            return "CoordinatedBackoff is active";
        }
        ExtensionContext ctx = context;
        if (ctx != null) {
            boolean paused = ctx.admin().cluster().topics().stream()
                .filter(t -> t.name().equals(topic))
                .findFirst()
                .map(t -> t.paused())
                .orElse(false);
            if (paused) {
                return "topic is paused";
            }
        }
        return null;
    }

    private static @Nullable Long findRevivedCopyId(VardeAdmin admin, long deadTaskId) {
        List<AdminAction> actions = admin.history().ofTask(deadTaskId, null, 5);
        for (AdminAction action : actions) {
            if (action.kind() == AdminAction.Kind.REVIVE && !action.copyIds().isEmpty()) {
                return action.copyIds().getFirst();
            }
        }
        return null;
    }

    private @Nullable Integer claimLease(ExtensionContext ctx, String topic) {
        Instant now = clock.instant();
        Instant leaseUntil = now.plus(probeTimeout).plusSeconds(30);
        try {
            return ExtensionJdbc.inAutoCommit(ctx.dataSource(), conn -> {
                try (PreparedStatement ps = conn.prepareStatement(CLAIM_SQL)) {
                    ps.setString(1, topic);
                    ps.setLong(2, ctx.nodeId());
                    ps.setTimestamp(3, Timestamp.from(leaseUntil));
                    ps.setTimestamp(4, Timestamp.from(now));
                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() ? rs.getInt(1) : null;
                    }
                }
            });
        } catch (SQLException e) {
            log.warn("CanaryAutoRevive '{}' failed to claim lease for '{}': {}", name, topic, e.toString());
            return null;
        }
    }

    private void updateLease(
        ExtensionContext ctx, String topic, State state, @Nullable Long canaryTaskId, int failures, @Nullable Double rate
    ) {
        Instant now = clock.instant();
        Instant leaseUntil = now.plus(probeTimeout).plusSeconds(30);
        try {
            ExtensionJdbc.inAutoCommit(ctx.dataSource(), conn -> {
                try (PreparedStatement ps = conn.prepareStatement(UPDATE_SQL)) {
                    ps.setShort(1, state.code);
                    if (canaryTaskId != null) {
                        ps.setLong(2, canaryTaskId);
                    } else {
                        ps.setNull(2, Types.BIGINT);
                    }
                    ps.setTimestamp(3, Timestamp.from(leaseUntil));
                    ps.setNull(4, Types.TIMESTAMP_WITH_TIMEZONE);
                    ps.setInt(5, failures);
                    if (rate != null) {
                        ps.setDouble(6, rate);
                    } else {
                        ps.setNull(6, Types.DOUBLE);
                    }
                    ps.setTimestamp(7, Timestamp.from(now));
                    ps.setString(8, topic);
                    ps.setLong(9, ctx.nodeId());
                    ps.executeUpdate();
                    return null;
                }
            });
        } catch (SQLException e) {
            log.warn("CanaryAutoRevive '{}' failed to update lease for '{}': {}", name, topic, e.toString());
        }
    }

    private void releaseLease(
        ExtensionContext ctx, String topic, State finalState, @Nullable Instant cooldownUntil, int failures
    ) {
        localStates.put(topic, finalState);
        Instant now = clock.instant();
        try {
            ExtensionJdbc.inAutoCommit(ctx.dataSource(), conn -> {
                try (PreparedStatement ps = conn.prepareStatement(RELEASE_SQL)) {
                    ps.setShort(1, finalState.code);
                    if (cooldownUntil != null) {
                        ps.setTimestamp(2, Timestamp.from(cooldownUntil));
                    } else {
                        ps.setNull(2, Types.TIMESTAMP_WITH_TIMEZONE);
                    }
                    ps.setInt(3, failures);
                    ps.setTimestamp(4, Timestamp.from(now));
                    ps.setString(5, topic);
                    ps.setLong(6, ctx.nodeId());
                    ps.executeUpdate();
                    return null;
                }
            });
        } catch (SQLException e) {
            log.warn("CanaryAutoRevive '{}' failed to release lease for '{}': {}", name, topic, e.toString());
        }
    }

    private Duration computeCooldown(int consecutiveFailures) {
        long shift = Math.min(consecutiveFailures - 1, 10);
        long millis = baseCooldown.toMillis() * (1L << shift);
        return Duration.ofMillis(Math.min(millis, maxCooldown.toMillis()));
    }

    private void notifyListener(String topic, Outcome outcome, int revivedTotal, @Nullable String detail) {
        Listener cb = listener;
        if (cb != null) {
            try {
                cb.onEvent(topic, outcome, revivedTotal, detail);
            } catch (RuntimeException e) {
                log.warn("CanaryAutoRevive '{}' listener failed: {}", name, e.toString());
            }
        }
    }

    public static final class Builder extends ExtensionBuilder<Builder> {
        private @Nullable CircuitBreaker circuitBreaker;
        private @Nullable PostgresLoadShedder loadShedder;
        private @Nullable CoordinatedBackoff coordinatedBackoff;
        private @Nullable Duration periodicInterval;
        private double initialRate = 5.0;
        private double maxRate = 50.0;
        private int waveSize = 100;
        private Duration probeTimeout = Duration.ofMinutes(2);
        private Duration probePollInterval = Duration.ofSeconds(1);
        private Duration baseCooldown = Duration.ofMinutes(5);
        private Duration maxCooldown = Duration.ofHours(1);
        private @Nullable Listener listener;

        private Builder() {
            super("canary-auto-revive");
        }

        @Override
        Builder self() {
            return this;
        }

        /** Triggers a canary probe whenever {@code breaker} transitions {@code HALF_OPEN -> CLOSED} and aborts ramping if it re-opens. */
        public Builder onCircuitClose(CircuitBreaker breaker) {
            this.circuitBreaker = Objects.requireNonNull(breaker, "breaker");
            return this;
        }

        /** Aborts ramping if {@code shedder} enters {@link PostgresLoadShedder.PressureLevel#CRITICAL}. */
        public Builder guardedBy(PostgresLoadShedder shedder) {
            this.loadShedder = Objects.requireNonNull(shedder, "shedder");
            return this;
        }

        /** Aborts ramping if {@code backoff} is active for the topic. */
        public Builder guardedBy(CoordinatedBackoff backoff) {
            this.coordinatedBackoff = Objects.requireNonNull(backoff, "backoff");
            return this;
        }

        /** Also checks for dead letters periodically at this interval. */
        public Builder periodicAfter(Duration interval) {
            this.periodicInterval = positive(interval, "interval");
            return this;
        }

        /** Initial and maximum revive rates (tasks/sec) for the post-canary ramp (default 5/sec -> 50/sec). */
        public Builder rampRate(double initialTasksPerSecond, double maxTasksPerSecond) {
            if (!Double.isFinite(initialTasksPerSecond) || initialTasksPerSecond <= 0.0
                || !Double.isFinite(maxTasksPerSecond) || maxTasksPerSecond < initialTasksPerSecond) {
                throw new IllegalArgumentException("rampRate must satisfy 0 < initial <= max");
            }
            this.initialRate = initialTasksPerSecond;
            this.maxRate = maxTasksPerSecond;
            return this;
        }

        /** Maximum tasks revived per wave during ramping (default 100). */
        public Builder waveSize(int waveSize) {
            this.waveSize = atLeastOne(waveSize, "waveSize");
            return this;
        }

        /** Maximum time to wait for the single canary task to succeed before treating it as failed (default 2 min). */
        public Builder probeTimeout(Duration probeTimeout) {
            this.probeTimeout = positive(probeTimeout, "probeTimeout");
            return this;
        }

        /** How often to poll the canary task's status while probing (default 1 s). */
        public Builder probePollInterval(Duration probePollInterval) {
            this.probePollInterval = positive(probePollInterval, "probePollInterval");
            return this;
        }

        /** Base and maximum exponential cooldown after a failed canary probe (default 5 min .. 1 hr). */
        public Builder cooldown(Duration baseCooldown, Duration maxCooldown) {
            this.baseCooldown = positive(baseCooldown, "baseCooldown");
            this.maxCooldown = positive(maxCooldown, "maxCooldown");
            if (maxCooldown.compareTo(baseCooldown) < 0) {
                throw new IllegalArgumentException("maxCooldown must be >= baseCooldown");
            }
            return this;
        }

        public Builder listener(Listener listener) {
            this.listener = Objects.requireNonNull(listener, "listener");
            return this;
        }

        public CanaryAutoRevive build() {
            if (circuitBreaker == null && periodicInterval == null) {
                throw new IllegalStateException("Configure onCircuitClose(...) or periodicAfter(...)");
            }
            return new CanaryAutoRevive(this);
        }
    }
}
