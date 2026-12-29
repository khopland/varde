package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;

import org.jspecify.annotations.Nullable;

/**
 * Thread-safe AIMD + opt-in Gradient (short/long EWMA) concurrency controller with exact
 * {@link ClaimGate} permit accounting, start-timestamp wave-safe cooldowns, utilization-gated
 * growth, optional {@code retryAfter} pauses, optional cluster fair-share ceilings, and optional
 * {@link PoolHeadroomGuard} integration.
 */
final class AimdVegasLimiter {

    private static final double EPSILON = 1e-9;

    record Config(
        int minConcurrency,
        int maxConcurrency,
        int initialConcurrency,
        int unitSize,
        @Nullable Integer globalMaxConcurrency,
        double backoffRatio,
        double additiveIncrease,
        double minUtilizationToGrow,
        Duration backoffCooldown,
        Duration maxBackoffPause,
        boolean honorRetryAfter,
        Duration deferDelay,
        boolean latencyControlEnabled,
        double latencyTolerance,
        double latencyHoldThreshold,
        double latencySmoothing,
        double longLatencySmoothing,
        int minLatencySamples,
        Duration minLatencyFloor
    ) {}

    private final Config config;
    private final @Nullable PoolHeadroomGuard poolGuard;
    private final Set<String> boundTopics = ConcurrentHashMap.newKeySet();
    private final ReentrantLock lock = new ReentrantLock();

    // Guarded by lock
    private double fractionalLimit;
    private int inFlight;
    private final Set<String> waitingTopics = new LinkedHashSet<>();
    private double longRttNanos;
    private double shortRttNanos;
    private long latencySamples;
    private @Nullable Instant lastDropAt;
    private @Nullable Instant cooldownUntil;
    private @Nullable Instant pauseUntil;

    private long healthyCompletions;
    private long backpressureEvents;
    private long latencyTrimEvents;
    private long deferredClaims;
    private long poolShedEvents;

    private int effectiveCeiling;
    private int liveNodes = 1;

    AimdVegasLimiter(Config config, @Nullable PoolHeadroomGuard poolGuard) {
        this.config = config;
        this.poolGuard = poolGuard;
        this.effectiveCeiling = config.globalMaxConcurrency() != null
            ? Math.min(config.globalMaxConcurrency(), config.maxConcurrency())
            : config.maxConcurrency();
        this.fractionalLimit = effectiveCeiling == 0
            ? 0.0
            : Math.clamp(config.initialConcurrency(), config.minConcurrency(), this.effectiveCeiling);
    }

    void bindTopic(String topic) {
        boundTopics.add(topic);
    }

    Set<String> boundTopics() {
        return Set.copyOf(boundTopics);
    }

    int currentLimit() {
        lock.lock();
        try {
            return effectiveLimitLocked();
        } finally {
            lock.unlock();
        }
    }

    int inFlight() {
        lock.lock();
        try {
            return inFlight;
        } finally {
            lock.unlock();
        }
    }

    long deferredClaims() {
        lock.lock();
        try {
            return deferredClaims;
        } finally {
            lock.unlock();
        }
    }

    long backpressureEvents() {
        lock.lock();
        try {
            return backpressureEvents;
        } finally {
            lock.unlock();
        }
    }

    long latencyTrimEvents() {
        lock.lock();
        try {
            return latencyTrimEvents;
        } finally {
            lock.unlock();
        }
    }

    long poolShedEvents() {
        lock.lock();
        try {
            return poolShedEvents;
        } finally {
            lock.unlock();
        }
    }

    ClaimGate.ClaimPermit beforeClaim(
        String topic,
        int maxTasks,
        Instant now,
        PoolHeadroomGuard.@Nullable Assessment poolAssessment
    ) {
        lock.lock();
        try {
            int limit = effectiveLimitLocked();
            boolean poolShedding = poolAssessment != null && poolAssessment.shedding();
            if (poolAssessment != null && poolAssessment.shedding() && poolGuard != null) {
                int configuredFloor = poolGuard.policy().floorConcurrency();
                int floor = poolAssessment.trickleAllowed() ? Math.max(configuredFloor, 1) : configuredFloor;
                if (floor == 0) {
                    waitingTopics.add(topic);
                    deferredClaims++;
                    poolShedEvents++;
                    return ClaimGate.ClaimPermit.defer(poolGuard.policy().deferDelay());
                }
                limit = Math.min(limit, floor);
            }

            if (pauseUntil != null) {
                if (now.isBefore(pauseUntil)) {
                    waitingTopics.add(topic);
                    deferredClaims++;
                    return ClaimGate.ClaimPermit.defer(Duration.between(now, pauseUntil));
                }
                pauseUntil = null;
            }

            if (limit <= 0) {
                waitingTopics.add(topic);
                deferredClaims++;
                return ClaimGate.ClaimPermit.defer(config.deferDelay());
            }

            int taskCapacity = (int) Math.min(Integer.MAX_VALUE, (long) limit * config.unitSize());
            int available = taskCapacity - inFlight;
            if (available <= 0) {
                waitingTopics.add(topic);
                deferredClaims++;
                if (poolShedding && poolGuard != null) {
                    poolShedEvents++;
                    return ClaimGate.ClaimPermit.defer(poolGuard.policy().deferDelay());
                }
                return ClaimGate.ClaimPermit.defer(config.deferDelay());
            }

            waitingTopics.remove(topic);
            int grant = Math.min(maxTasks, available);
            inFlight += grant;
            if (poolShedding && grant < maxTasks) {
                poolShedEvents++;
            }
            return ClaimGate.ClaimPermit.allow(grant);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Refunds unused permits without waking any topic. Waking peer topics when a claim returns zero
     * rows would cause idle topics in {@code shared()} mode to ping-pong claim queries endlessly.
     */
    void afterClaim(int allowed, int claimed) {
        int unused = allowed - claimed;
        if (unused <= 0) {
            return;
        }
        lock.lock();
        try {
            inFlight = Math.max(0, inFlight - unused);
        } finally {
            lock.unlock();
        }
    }

    void onBatchFinished(int claimed, @Nullable ExtensionContext context) {
        List<String> toWake = List.of();
        lock.lock();
        try {
            inFlight = Math.max(0, inFlight - claimed);
            if (!waitingTopics.isEmpty() && hasRoomLocked(context)) {
                toWake = drainWaitingLocked();
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    void recordSuccess(Duration latency, Instant taskStartedAt, ExtensionContext context) {
        Instant now = context.clock().instant();
        List<String> toWake = List.of();
        lock.lock();
        try {
            healthyCompletions++;
            long sampleNanos = Math.max(0L, latency.toNanos());
            if (sampleNanos > 0L) {
                latencySamples++;
                if (longRttNanos == 0.0) {
                    longRttNanos = sampleNanos;
                    shortRttNanos = sampleNanos;
                } else {
                    double shortAlpha = config.latencySmoothing();
                    double longAlpha = config.longLatencySmoothing();
                    shortRttNanos = shortAlpha * sampleNanos + (1.0 - shortAlpha) * shortRttNanos;
                    longRttNanos = longAlpha * sampleNanos + (1.0 - longAlpha) * longRttNanos;
                }
            }

            if (cooldownUntil != null) {
                if (now.isBefore(cooldownUntil)) {
                    return;
                }
                cooldownUntil = null;
            }

            if (config.latencyControlEnabled()
                    && latencySamples >= config.minLatencySamples()
                    && longRttNanos > 0.0
                    && longRttNanos >= config.minLatencyFloor().toNanos()) {
                double ratio = shortRttNanos / longRttNanos;
                double sampleRatio = sampleNanos / longRttNanos;
                if (ratio > config.latencyTolerance() && sampleRatio > config.latencyHoldThreshold()) {
                    // Wave-safe: only trim if this task started after the previous drop
                    if (lastDropAt == null || taskStartedAt.isAfter(lastDropAt)) {
                        double gradient = longRttNanos / shortRttNanos;
                        double factor = Math.max(config.backoffRatio(), Math.min(gradient, 0.95));
                        latencyTrimEvents++;
                        applyDropLocked(now, factor, null);
                    }
                    return;
                }
                if (ratio > config.latencyHoldThreshold()) {
                    return;
                }
            }

            int before = effectiveLimitLocked();
            if (before > 0 && before < effectiveCeiling && isUtilizedEnoughToGrowLocked(before)) {
                double step = config.additiveIncrease() / before;
                fractionalLimit = Math.min(effectiveCeiling, fractionalLimit + step);
                int after = effectiveLimitLocked();
                if (after > before && !waitingTopics.isEmpty() && hasRoomLocked(context)) {
                    toWake = drainWaitingLocked();
                }
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    void recordBackpressure(Instant taskStartedAt, @Nullable Duration retryAfter, ExtensionContext context) {
        Instant now = context.clock().instant();
        lock.lock();
        try {
            boolean oldWave = lastDropAt != null && !taskStartedAt.isAfter(lastDropAt);
            boolean inCooldown = cooldownUntil != null && now.isBefore(cooldownUntil);
            if (oldWave || inCooldown) {
                backpressureEvents++;
                extendPauseLocked(now, retryAfter);
            } else {
                cooldownUntil = null;
                applyDropLocked(now, config.backoffRatio(), retryAfter);
            }
        } finally {
            lock.unlock();
        }
    }

    void applyClusterNodes(List<VardeAdmin.NodeInfo> nodes, ExtensionContext context) {
        Integer globalMax = config.globalMaxConcurrency();
        if (globalMax == null) {
            return;
        }
        long myNodeId = context.nodeId();
        List<VardeAdmin.NodeInfo> alive = nodes.stream().filter(VardeAdmin.NodeInfo::alive).toList();
        boolean hasTopicLists = alive.stream().anyMatch(n -> !n.topics().isEmpty());
        Set<String> topics = boundTopics;

        List<Long> matchingIds = new ArrayList<>();
        for (VardeAdmin.NodeInfo node : alive) {
            if (!hasTopicLists || node.id() == myNodeId || handlesAny(node.topics(), topics)) {
                matchingIds.add(node.id());
            }
        }
        if (myNodeId > 0L && !matchingIds.contains(myNodeId)) {
            matchingIds.add(myNodeId);
        }
        matchingIds.sort(Comparator.naturalOrder());

        int count = Math.max(1, matchingIds.size());
        int rank = myNodeId > 0L ? Math.max(0, matchingIds.indexOf(myNodeId)) : 0;
        int share = globalMax / count + (rank < globalMax % count ? 1 : 0);
        // Never lift share above globalMax/count distribution so cluster sum never exceeds globalMax
        int newCeiling = Math.min(share, config.maxConcurrency());

        List<String> toWake = List.of();
        lock.lock();
        try {
            int previousCeiling = effectiveCeiling;
            liveNodes = count;
            effectiveCeiling = newCeiling;
            if (effectiveCeiling == 0) {
                fractionalLimit = 0.0;
            } else {
                int floor = Math.min(config.minConcurrency(), effectiveCeiling);
                if (fractionalLimit > effectiveCeiling) {
                    fractionalLimit = effectiveCeiling;
                } else if (fractionalLimit < floor) {
                    fractionalLimit = floor;
                }
            }
            if (effectiveCeiling > previousCeiling && !waitingTopics.isEmpty() && hasRoomLocked(context)) {
                toWake = drainWaitingLocked();
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    void wakeWaiting(ExtensionContext context) {
        List<String> toWake;
        lock.lock();
        try {
            toWake = drainWaitingLocked();
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    /** Pure read-only snapshot; never queries the pool or triggers topic wakes. */
    ConcurrencySnapshot snapshot(@Nullable ExtensionContext context) {
        Instant now = context != null ? context.clock().instant() : Instant.EPOCH;
        PoolHeadroomGuard.Assessment poolAssessment = poolGuard != null ? poolGuard.lastAssessment() : null;
        lock.lock();
        try {
            int limit = effectiveLimitLocked();
            ConcurrencySnapshot.State state = ConcurrencySnapshot.State.NORMAL;
            Duration remaining = Duration.ZERO;
            if (poolAssessment != null && poolAssessment.shedding()) {
                state = ConcurrencySnapshot.State.POOL_SHED;
            } else if (pauseUntil != null && now.isBefore(pauseUntil)) {
                state = ConcurrencySnapshot.State.BACKOFF_PAUSE;
                remaining = Duration.between(now, pauseUntil);
            } else if (cooldownUntil != null && now.isBefore(cooldownUntil)) {
                state = ConcurrencySnapshot.State.COOLDOWN;
                remaining = Duration.between(now, cooldownUntil);
            }
            Duration baseline = longRttNanos > 0.0 ? Duration.ofNanos((long) longRttNanos) : null;
            Duration smoothed = shortRttNanos > 0.0 ? Duration.ofNanos((long) shortRttNanos) : null;
            return new ConcurrencySnapshot(
                limit,
                effectiveCeiling,
                config.minConcurrency(),
                config.maxConcurrency(),
                inFlight,
                baseline,
                smoothed,
                state,
                remaining,
                healthyCompletions,
                backpressureEvents,
                latencyTrimEvents,
                deferredClaims,
                poolShedEvents,
                liveNodes
            );
        } finally {
            lock.unlock();
        }
    }

    /** Pure read-only diagnostic string for {@code Varde.health()}. */
    String formatDiagnostic(@Nullable ExtensionContext context) {
        ConcurrencySnapshot snap = snapshot(context);
        StringBuilder sb = new StringBuilder();
        sb.append("limit=").append(snap.currentLimit()).append('/').append(snap.effectiveCeiling());
        if (config.unitSize() > 1) {
            sb.append(" batches");
        }
        if (config.globalMaxConcurrency() != null) {
            sb.append(" (global=").append(config.globalMaxConcurrency()).append(", nodes=").append(snap.liveNodes()).append(')');
        }
        sb.append(", inFlight=").append(snap.inFlight());
        if (snap.smoothedRtt() != null && snap.baselineRtt() != null) {
            sb.append(String.format(Locale.ROOT, ", rtt=%dms (long=%dms)",
                snap.smoothedRtt().toMillis(), snap.baselineRtt().toMillis()));
        }
        sb.append(", state=").append(snap.state());
        if (!snap.stateRemaining().isZero()) {
            sb.append('(').append(snap.stateRemaining().toMillis()).append("ms)");
        } else if (snap.state() == ConcurrencySnapshot.State.POOL_SHED && poolGuard != null) {
            sb.append('(').append(poolGuard.lastAssessment().reason()).append(')');
        }
        return sb.toString();
    }

    private boolean isUtilizedEnoughToGrowLocked(int currentLimit) {
        if (config.minUtilizationToGrow() <= 0.0) {
            return true;
        }
        int requiredUnits = Math.max(1, (int) Math.ceil(currentLimit * config.minUtilizationToGrow()));
        int inFlightUnits = (int) Math.ceil((double) inFlight / config.unitSize());
        return inFlightUnits >= requiredUnits;
    }

    private void applyDropLocked(Instant now, double factor, @Nullable Duration retryAfter) {
        backpressureEvents++;
        lastDropAt = now;
        if (effectiveCeiling <= 0) {
            extendPauseLocked(now, retryAfter);
            return;
        }
        int floor = Math.min(config.minConcurrency(), effectiveCeiling);
        int before = effectiveLimitLocked();
        double reduced = Math.floor(fractionalLimit * factor + EPSILON);
        if (before > floor && reduced >= before) {
            reduced = before - 1;
        }
        fractionalLimit = Math.clamp(reduced, floor, effectiveCeiling);
        if (!config.backoffCooldown().isZero()) {
            cooldownUntil = now.plus(config.backoffCooldown());
        }
        extendPauseLocked(now, retryAfter);
    }

    private void extendPauseLocked(Instant now, @Nullable Duration retryAfter) {
        if (!config.honorRetryAfter() || retryAfter == null || !retryAfter.isPositive() || config.maxBackoffPause().isZero()) {
            return;
        }
        Duration pause = retryAfter.compareTo(config.maxBackoffPause()) > 0 ? config.maxBackoffPause() : retryAfter;
        Instant until = now.plus(pause);
        if (pauseUntil == null || until.isAfter(pauseUntil)) {
            pauseUntil = until;
        }
    }

    private int effectiveLimitLocked() {
        if (effectiveCeiling <= 0) {
            return 0;
        }
        int floor = Math.min(config.minConcurrency(), effectiveCeiling);
        return Math.clamp((int) Math.floor(fractionalLimit + EPSILON), floor, effectiveCeiling);
    }

    private boolean hasRoomLocked(@Nullable ExtensionContext context) {
        if (poolGuard != null && poolGuard.isShedding()) {
            int floor = poolGuard.policy().floorConcurrency();
            if (floor == 0 || inFlight >= (long) floor * config.unitSize()) {
                return false;
            }
        }
        Instant now = context != null ? context.clock().instant() : null;
        if (pauseUntil != null && now != null && now.isBefore(pauseUntil)) {
            return false;
        }
        int limit = effectiveLimitLocked();
        return limit > 0 && inFlight < (long) limit * config.unitSize();
    }

    private List<String> drainWaitingLocked() {
        if (waitingTopics.isEmpty()) {
            return List.of();
        }
        List<String> copy = List.copyOf(waitingTopics);
        waitingTopics.clear();
        return copy;
    }

    private static boolean handlesAny(List<String> nodeTopics, Set<String> targetTopics) {
        for (String t : targetTopics) {
            if (nodeTopics.contains(t)) {
                return true;
            }
        }
        return false;
    }

    private static void wakeTopics(@Nullable ExtensionContext context, List<String> topics) {
        if (context == null || topics.isEmpty()) {
            return;
        }
        for (String topic : topics) {
            context.wakeTopic(topic);
        }
    }
}
