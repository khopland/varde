package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Thread-safe AIMD + Vegas/Gradient concurrency controller with exact {@link ClaimGate} permit
 * accounting, wave-safe cooldowns, optional {@code retryAfter} pauses, optional cluster fair-share
 * ceilings, and optional {@link PoolHeadroomGuard} integration.
 */
final class AimdVegasLimiter {

    private static final Logger log = LoggerFactory.getLogger(AimdVegasLimiter.class);
    private static final double EPSILON = 1e-9;

    record Config(
        int minConcurrency,
        int maxConcurrency,
        int initialConcurrency,
        @Nullable Integer globalMaxConcurrency,
        Duration nodeRefreshInterval,
        double backoffRatio,
        double additiveIncrease,
        Duration backoffCooldown,
        Duration maxBackoffPause,
        boolean honorRetryAfter,
        Duration deferDelay,
        double latencyTolerance,
        double latencyHoldThreshold,
        double latencySmoothing,
        double baselineDecay,
        int minLatencySamples,
        Duration minLatencyFloor
    ) {}

    private final String key;
    private final Config config;
    private final @Nullable PoolHeadroomGuard poolGuard;
    private final Set<String> boundTopics = ConcurrentHashMap.newKeySet();
    private final ReentrantLock lock = new ReentrantLock();

    // Guarded by lock
    private double fractionalLimit;
    private int inFlight;
    private boolean waitingForPermit;
    private double baselineRttNanos;
    private double smoothedRttNanos;
    private long latencySamples;
    private @Nullable Instant cooldownUntil;
    private @Nullable Instant pauseUntil;

    private long healthyCompletions;
    private long backpressureEvents;
    private long latencyTrimEvents;
    private long deferredClaims;
    private long poolShedEvents;

    // Cluster fair-share cache (only used when config.globalMaxConcurrency != null)
    private int effectiveCeiling;
    private int liveNodes = 1;
    private @Nullable Instant nextClusterRefresh;

    AimdVegasLimiter(String key, Config config, @Nullable PoolHeadroomGuard poolGuard) {
        this.key = key;
        this.config = config;
        this.poolGuard = poolGuard;
        this.effectiveCeiling = config.globalMaxConcurrency() != null
            ? Math.clamp(config.globalMaxConcurrency(), config.minConcurrency(), config.maxConcurrency())
            : config.maxConcurrency();
        this.fractionalLimit = Math.clamp(config.initialConcurrency(), config.minConcurrency(), this.effectiveCeiling);
    }

    void bindTopic(String topic) {
        boundTopics.add(topic);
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

    ClaimGate.ClaimPermit beforeClaim(String topic, int maxTasks, ExtensionContext context) {
        Instant now = context.clock().instant();
        maybeRefreshClusterCeiling(topic, context, now);

        PoolHeadroomGuard.Assessment poolAssessment = null;
        if (poolGuard != null) {
            poolAssessment = poolGuard.evaluate(context);
            if (poolAssessment.recovered()) {
                wakeWaiting(context);
            }
        }

        lock.lock();
        try {
            int limit = effectiveLimitLocked();
            boolean poolShedding = poolAssessment != null && poolAssessment.shedding();
            if (poolShedding && poolGuard != null) {
                int floor = poolGuard.policy().floorConcurrency();
                if (floor == 0) {
                    waitingForPermit = true;
                    deferredClaims++;
                    poolShedEvents++;
                    return ClaimGate.ClaimPermit.defer(poolGuard.policy().deferDelay());
                }
                limit = Math.min(limit, floor);
            }

            if (pauseUntil != null) {
                if (now.isBefore(pauseUntil)) {
                    waitingForPermit = true;
                    deferredClaims++;
                    return ClaimGate.ClaimPermit.defer(Duration.between(now, pauseUntil));
                }
                pauseUntil = null;
            }

            int available = limit - inFlight;
            if (available <= 0) {
                waitingForPermit = true;
                deferredClaims++;
                if (poolShedding && poolGuard != null) {
                    poolShedEvents++;
                    return ClaimGate.ClaimPermit.defer(poolGuard.policy().deferDelay());
                }
                return ClaimGate.ClaimPermit.defer(config.deferDelay());
            }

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

    void afterClaim(String topic, int allowed, int claimed, @Nullable ExtensionContext context) {
        int unused = allowed - claimed;
        if (unused <= 0) {
            return;
        }
        boolean shouldWakeOthers = false;
        lock.lock();
        try {
            inFlight = Math.max(0, inFlight - unused);
            // Never wake the topic that just came up short/empty (would ping-pong slots on an empty queue).
            // In shared() mode, other bound topics may still have ready work waiting for the refunded permits.
            if (waitingForPermit && boundTopics.size() > 1 && hasRoomLocked(context)) {
                waitingForPermit = false;
                shouldWakeOthers = true;
            }
        } finally {
            lock.unlock();
        }
        if (shouldWakeOthers && context != null) {
            for (String bound : boundTopics) {
                if (!bound.equals(topic)) {
                    context.wakeTopic(bound);
                }
            }
        }
    }

    void onBatchFinished(int claimed, @Nullable ExtensionContext context) {
        boolean shouldWake = false;
        lock.lock();
        try {
            inFlight = Math.max(0, inFlight - claimed);
            if (waitingForPermit && hasRoomLocked(context)) {
                waitingForPermit = false;
                shouldWake = true;
            }
        } finally {
            lock.unlock();
        }
        if (shouldWake && context != null) {
            wakeBoundTopics(context);
        }
    }

    void recordSuccess(Duration latency, ExtensionContext context) {
        Instant now = context.clock().instant();
        boolean shouldWake = false;
        lock.lock();
        try {
            healthyCompletions++;
            long sampleNanos = Math.max(0L, latency.toNanos());
            if (sampleNanos > 0L) {
                latencySamples++;
                if (baselineRttNanos == 0.0) {
                    baselineRttNanos = sampleNanos;
                    smoothedRttNanos = sampleNanos;
                } else {
                    double alpha = config.latencySmoothing();
                    smoothedRttNanos = alpha * sampleNanos + (1.0 - alpha) * smoothedRttNanos;
                    if (sampleNanos < baselineRttNanos) {
                        baselineRttNanos = sampleNanos;
                    } else if (smoothedRttNanos > baselineRttNanos && config.baselineDecay() > 0.0) {
                        baselineRttNanos += config.baselineDecay() * (smoothedRttNanos - baselineRttNanos);
                    }
                }
            }

            if (cooldownUntil != null) {
                if (now.isBefore(cooldownUntil)) {
                    return;
                }
                cooldownUntil = null;
            }

            long minFloorNanos = config.minLatencyFloor().toNanos();
            if (latencySamples >= config.minLatencySamples()
                    && baselineRttNanos > 0.0
                    && baselineRttNanos >= minFloorNanos) {
                double ratio = smoothedRttNanos / baselineRttNanos;
                double sampleRatio = sampleNanos / baselineRttNanos;
                if (ratio > config.latencyTolerance() && sampleRatio > config.latencyHoldThreshold()) {
                    double gradient = baselineRttNanos / smoothedRttNanos;
                    double factor = Math.max(config.backoffRatio(), Math.min(gradient, 0.95));
                    latencyTrimEvents++;
                    applyDropLocked(now, factor, null);
                    return;
                }
                if (ratio > config.latencyHoldThreshold()) {
                    return;
                }
            }

            int before = effectiveLimitLocked();
            if (before < effectiveCeiling) {
                double step = config.additiveIncrease() / before;
                fractionalLimit = Math.min(effectiveCeiling, fractionalLimit + step);
                int after = effectiveLimitLocked();
                if (after > before && waitingForPermit && hasRoomLocked(context)) {
                    waitingForPermit = false;
                    shouldWake = true;
                }
            }
        } finally {
            lock.unlock();
        }
        if (shouldWake) {
            wakeBoundTopics(context);
        }
    }

    void recordBackpressure(@Nullable Duration retryAfter, ExtensionContext context) {
        Instant now = context.clock().instant();
        lock.lock();
        try {
            boolean inCooldown = cooldownUntil != null && now.isBefore(cooldownUntil);
            if (inCooldown) {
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

    void wakeWaiting(ExtensionContext context) {
        boolean shouldWake = false;
        lock.lock();
        try {
            if (waitingForPermit) {
                waitingForPermit = false;
                shouldWake = true;
            }
        } finally {
            lock.unlock();
        }
        if (shouldWake) {
            wakeBoundTopics(context);
        }
    }

    void refreshClusterNow(ExtensionContext context) {
        if (config.globalMaxConcurrency() == null) {
            return;
        }
        String topic = boundTopics.stream().findFirst().orElse(key);
        Instant now = context.clock().instant();
        lock.lock();
        try {
            nextClusterRefresh = null;
        } finally {
            lock.unlock();
        }
        maybeRefreshClusterCeiling(topic, context, now);
    }

    ConcurrencySnapshot snapshot(@Nullable ExtensionContext context) {
        Instant now = context != null ? context.clock().instant() : Instant.EPOCH;
        PoolHeadroomGuard.Assessment poolAssessment = null;
        if (poolGuard != null) {
            poolAssessment = context != null ? poolGuard.evaluate(context) : poolGuard.lastAssessment();
            if (context != null && poolAssessment.recovered()) {
                wakeWaiting(context);
            }
        }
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
            Duration baseline = baselineRttNanos > 0.0 ? Duration.ofNanos((long) baselineRttNanos) : null;
            Duration smoothed = smoothedRttNanos > 0.0 ? Duration.ofNanos((long) smoothedRttNanos) : null;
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

    String formatDiagnostic(@Nullable ExtensionContext context) {
        ConcurrencySnapshot snap = snapshot(context);
        StringBuilder sb = new StringBuilder();
        sb.append("limit=").append(snap.currentLimit()).append('/').append(snap.effectiveCeiling());
        if (config.globalMaxConcurrency() != null) {
            sb.append(" (global=").append(config.globalMaxConcurrency()).append(", nodes=").append(snap.liveNodes()).append(')');
        }
        sb.append(", inFlight=").append(snap.inFlight());
        if (snap.smoothedRtt() != null && snap.baselineRtt() != null) {
            sb.append(String.format(Locale.ROOT, ", rtt=%dms (baseline=%dms)",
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

    private void applyDropLocked(Instant now, double factor, @Nullable Duration retryAfter) {
        backpressureEvents++;
        int before = effectiveLimitLocked();
        double reduced = Math.floor(fractionalLimit * factor + EPSILON);
        if (before > config.minConcurrency() && reduced >= before) {
            reduced = before - 1;
        }
        fractionalLimit = Math.clamp(reduced, config.minConcurrency(), effectiveCeiling);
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
        return Math.clamp((int) Math.floor(fractionalLimit + EPSILON), config.minConcurrency(), effectiveCeiling);
    }

    private boolean hasRoomLocked(@Nullable ExtensionContext context) {
        if (poolGuard != null && poolGuard.isShedding()) {
            int floor = poolGuard.policy().floorConcurrency();
            if (floor == 0 || inFlight >= floor) {
                return false;
            }
        }
        Instant now = context != null ? context.clock().instant() : null;
        if (pauseUntil != null && now != null && now.isBefore(pauseUntil)) {
            return false;
        }
        return inFlight < effectiveLimitLocked();
    }

    private void maybeRefreshClusterCeiling(String topic, ExtensionContext context, Instant now) {
        Integer globalMax = config.globalMaxConcurrency();
        if (globalMax == null) {
            return;
        }
        lock.lock();
        try {
            if (nextClusterRefresh != null && now.isBefore(nextClusterRefresh)) {
                return;
            }
            nextClusterRefresh = now.plus(config.nodeRefreshInterval());
        } finally {
            lock.unlock();
        }

        List<VardeAdmin.NodeInfo> nodes;
        try {
            nodes = context.admin().cluster().nodes();
        } catch (RuntimeException e) {
            log.debug("Could not refresh cluster nodes for adaptive limiter '{}': {}", key, e.toString());
            return;
        }

        long myNodeId = context.nodeId();
        List<VardeAdmin.NodeInfo> alive = nodes.stream().filter(VardeAdmin.NodeInfo::alive).toList();
        boolean hasTopicLists = alive.stream().anyMatch(n -> !n.topics().isEmpty());
        List<Long> matchingIds = new ArrayList<>();
        for (VardeAdmin.NodeInfo node : alive) {
            if (!hasTopicLists || node.id() == myNodeId || node.topics().contains(topic)) {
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
        int newCeiling = Math.clamp(share, config.minConcurrency(), config.maxConcurrency());

        boolean wake = false;
        lock.lock();
        try {
            int previousCeiling = effectiveCeiling;
            liveNodes = count;
            effectiveCeiling = newCeiling;
            if (fractionalLimit > effectiveCeiling) {
                fractionalLimit = effectiveCeiling;
            }
            if (effectiveCeiling > previousCeiling && waitingForPermit) {
                waitingForPermit = false;
                wake = true;
            }
        } finally {
            lock.unlock();
        }
        if (wake) {
            wakeBoundTopics(context);
        }
    }

    private void wakeBoundTopics(ExtensionContext context) {
        for (String topic : boundTopics) {
            context.wakeTopic(topic);
        }
    }
}
