package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;

import org.jspecify.annotations.Nullable;

/**
 * Thread-safe AIMD concurrency controller with exact {@link ClaimGate} permit accounting (1 permit
 * per task for single-task topics, 1 permit per non-empty batch for {@code BatchHandler} topics),
 * start-timestamp wave-safe cooldowns, utilization-gated additive growth, bounded fair handoff in
 * {@code shared()} mode, optional {@code retryAfter} pauses, optional cluster fair-share ceilings,
 * and optional {@link PoolHeadroomGuard} integration.
 */
final class AimdLimiter {

    private static final double EPSILON = 1e-9;
    private static final Duration SHARED_YIELD_WINDOW = Duration.ofMillis(10);
    private static final Duration SHARED_YIELD_DEFER = Duration.ofMillis(5);

    record Config(
        boolean shared,
        int minConcurrency,
        int maxConcurrency,
        int initialConcurrency,
        @Nullable Integer globalMaxConcurrency,
        double backoffRatio,
        double additiveIncrease,
        double minUtilizationToGrow,
        Duration backoffCooldown,
        Duration maxBackoffPause,
        boolean honorRetryAfter,
        Duration deferDelay
    ) {}

    private final Config config;
    private final @Nullable PoolHeadroomGuard poolGuard;
    private final Set<String> boundTopics = ConcurrentHashMap.newKeySet();
    private final ReentrantLock lock = new ReentrantLock();

    // Guarded by lock
    private double fractionalLimit;
    private int inFlight;
    private final Set<String> waitingTopics = new LinkedHashSet<>();
    private final Set<String> preferredTopics = new LinkedHashSet<>();
    private final Set<String> foundWork = new LinkedHashSet<>();
    private final Map<String, Instant> emptyCooldownUntil = new HashMap<>();
    private @Nullable Instant yieldSetAt;
    private @Nullable Instant yieldUntilClock;
    private @Nullable Instant lastDropAt;
    private @Nullable Instant cooldownUntil;
    private @Nullable Instant pauseUntil;

    private long healthyCompletions;
    private long backpressureEvents;
    private long deferredClaims;
    private long poolShedEvents;

    private int effectiveCeiling;
    private int liveNodes = 1;
    private boolean needsInitialClusterSync;
    private boolean anyBatchTopic;
    private @Nullable Integer runtimePerNode;
    private @Nullable Integer runtimeGlobalMax;
    private volatile boolean hasGlobalMax;

    AimdLimiter(Config config, @Nullable PoolHeadroomGuard poolGuard) {
        this.config = config;
        this.poolGuard = poolGuard;
        this.hasGlobalMax = config.globalMaxConcurrency() != null;
        this.needsInitialClusterSync = config.globalMaxConcurrency() != null;
        int maxBound = config.globalMaxConcurrency() != null
            ? Math.min(config.globalMaxConcurrency(), config.maxConcurrency())
            : config.maxConcurrency();
        // Start conservatively if globalMaxConcurrency is set and the first cluster refresh hasn't succeeded yet.
        this.effectiveCeiling = config.globalMaxConcurrency() != null
            ? Math.min(config.minConcurrency(), maxBound)
            : maxBound;
        int floor = Math.min(config.minConcurrency(), this.effectiveCeiling);
        this.fractionalLimit = this.effectiveCeiling == 0
            ? 0.0
            : Math.clamp(config.initialConcurrency(), floor, this.effectiveCeiling);
    }

    boolean hasGlobalMax() {
        return hasGlobalMax;
    }

    void bindTopic(String topic, boolean batchTopic) {
        boundTopics.add(topic);
        if (batchTopic) {
            lock.lock();
            try {
                anyBatchTopic = true;
            } finally {
                lock.unlock();
            }
        }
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
        boolean batchTopic,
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

            if (config.shared() && !preferredTopics.isEmpty()) {
                if (yieldUntilClock != null
                        && (!now.isBefore(yieldUntilClock) || (yieldSetAt != null && now.isBefore(yieldSetAt)))) {
                    preferredTopics.clear();
                } else {
                    preferredTopics.remove(topic);
                }
            }

            int available = limit - inFlight;
            if (available <= 0) {
                addWaitingLocked(topic, now);
                deferredClaims++;
                if (poolShedding && poolGuard != null) {
                    poolShedEvents++;
                    return ClaimGate.ClaimPermit.defer(poolGuard.policy().deferDelay());
                }
                return ClaimGate.ClaimPermit.defer(config.deferDelay());
            }

            // In shared mode, briefly reserve 1 permit per recently woken waiting topic so a busy
            // topic looping immediately in TopicWorker cannot monopolize released permits.
            if (config.shared() && !preferredTopics.isEmpty()) {
                int reserved = Math.min(preferredTopics.size(), limit);
                int effectiveAvailable = available - reserved;
                if (effectiveAvailable <= 0) {
                    addWaitingLocked(topic, now);
                    deferredClaims++;
                    Duration yield = config.deferDelay().compareTo(SHARED_YIELD_DEFER) < 0
                        ? config.deferDelay()
                        : SHARED_YIELD_DEFER;
                    return ClaimGate.ClaimPermit.defer(yield);
                }
                available = effectiveAvailable;
            }

            waitingTopics.remove(topic);
            if (batchTopic) {
                inFlight += 1;
                return ClaimGate.ClaimPermit.allow(maxTasks);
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

    /**
     * Refunds unused permits after a claim.
     *
     * <p>In {@code shared()} mode, topics that found work ({@code claimed > 0}) are tracked in
     * {@code foundWork}; an empty claim ({@code claimed == 0}) removes the topic from
     * {@code foundWork}, {@code waitingTopics}, and {@code preferredTopics} and wakes only waiting
     * peers known to have work. Because every empty claim removes itself from {@code foundWork},
     * idle topics can never ping-pong claim queries against Postgres, while a busy peer resumes
     * immediately after yielding to a quiet topic whose queue turned out empty.
     */
    void afterClaim(String topic, int allowed, int claimed, boolean batchTopic, @Nullable ExtensionContext context) {
        int refund = batchTopic ? (claimed == 0 ? 1 : 0) : Math.max(0, allowed - claimed);
        if (refund == 0 && !config.shared()) {
            return;
        }
        List<String> toWake = List.of();
        lock.lock();
        try {
            if (refund > 0) {
                inFlight = Math.max(0, inFlight - refund);
            }
            if (config.shared()) {
                if (claimed > 0) {
                    foundWork.add(topic);
                    emptyCooldownUntil.remove(topic);
                } else {
                    foundWork.remove(topic);
                    waitingTopics.remove(topic);
                    preferredTopics.remove(topic);
                    if (context != null) {
                        emptyCooldownUntil.put(topic, context.clock().instant().plus(SHARED_YIELD_WINDOW));
                    }
                }
                if (refund > 0 && !waitingTopics.isEmpty() && hasRoomLocked(context)) {
                    toWake = drainWaitingWithWorkLocked(topic);
                }
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    void onBatchFinished(int claimed, boolean batchTopic, @Nullable ExtensionContext context) {
        int release = batchTopic ? (claimed > 0 ? 1 : 0) : claimed;
        if (release <= 0) {
            return;
        }
        List<String> toWake = List.of();
        lock.lock();
        try {
            inFlight = Math.max(0, inFlight - release);
            if (!waitingTopics.isEmpty() && hasRoomLocked(context)) {
                toWake = drainWaitingLocked(context);
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    void recordSuccess(ExtensionContext context) {
        Instant now = context.clock().instant();
        List<String> toWake = List.of();
        lock.lock();
        try {
            healthyCompletions++;
            if (cooldownUntil != null) {
                if (now.isBefore(cooldownUntil)) {
                    return;
                }
                cooldownUntil = null;
            }

            int before = effectiveLimitLocked();
            if (before > 0 && before < effectiveCeiling && isUtilizedEnoughToGrowLocked(before)) {
                double step = config.additiveIncrease() / before;
                fractionalLimit = Math.min(effectiveCeiling, fractionalLimit + step);
                int after = effectiveLimitLocked();
                if (after > before && !waitingTopics.isEmpty() && hasRoomLocked(context)) {
                    toWake = drainWaitingLocked(context);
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

    private record ShareResult(int liveNodes, int share) {}

    private ShareResult computeShare(int globalMax, List<VardeAdmin.NodeInfo> nodes, long myNodeId) {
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
        return new ShareResult(count, share);
    }

    void applyRuntimeOverride(
        @Nullable Integer perNode,
        @Nullable Integer globalMax,
        @Nullable List<VardeAdmin.NodeInfo> nodes,
        ExtensionContext context
    ) {
        List<String> toWake = List.of();
        lock.lock();
        try {
            runtimePerNode = perNode;
            runtimeGlobalMax = globalMax;
            Integer activeGlobal = effectiveGlobalMaxLocked();
            hasGlobalMax = activeGlobal != null;
            int activeMax = effectiveMaxLocked();
            int previousCeiling = effectiveCeiling;
            if (activeGlobal == null) {
                liveNodes = 1;
                needsInitialClusterSync = false;
                effectiveCeiling = activeMax;
                clampFractionalLocked();
            } else if (nodes != null) {
                ShareResult result = computeShare(activeGlobal, nodes, context.nodeId());
                liveNodes = result.liveNodes();
                effectiveCeiling = Math.min(result.share(), activeMax);
                needsInitialClusterSync = false;
                clampFractionalLocked();
            } else {
                int maxBound = Math.min(activeGlobal, activeMax);
                if (effectiveCeiling > maxBound) {
                    effectiveCeiling = maxBound;
                    clampFractionalLocked();
                }
            }
            if (effectiveCeiling > previousCeiling && !waitingTopics.isEmpty() && hasRoomLocked(context)) {
                toWake = drainWaitingLocked(context);
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    void applyClusterNodes(List<VardeAdmin.NodeInfo> nodes, ExtensionContext context) {
        List<String> toWake = List.of();
        lock.lock();
        try {
            Integer globalMax = effectiveGlobalMaxLocked();
            if (globalMax == null) {
                return;
            }
            int activeMax = effectiveMaxLocked();
            ShareResult result = computeShare(globalMax, nodes, context.nodeId());
            // Never lift share above globalMax/count distribution so cluster sum never exceeds globalMax
            int newCeiling = Math.min(result.share(), activeMax);
            int previousCeiling = effectiveCeiling;
            liveNodes = result.liveNodes();
            effectiveCeiling = newCeiling;
            if (needsInitialClusterSync) {
                needsInitialClusterSync = false;
                if (effectiveCeiling == 0) {
                    fractionalLimit = 0.0;
                } else {
                    int floor = Math.min(config.minConcurrency(), effectiveCeiling);
                    fractionalLimit = Math.clamp(config.initialConcurrency(), floor, effectiveCeiling);
                }
            } else {
                clampFractionalLocked();
            }
            if (effectiveCeiling > previousCeiling && !waitingTopics.isEmpty() && hasRoomLocked(context)) {
                toWake = drainWaitingLocked(context);
            }
        } finally {
            lock.unlock();
        }
        wakeTopics(context, toWake);
    }

    private int effectiveMaxLocked() {
        return runtimePerNode != null ? runtimePerNode : config.maxConcurrency();
    }

    private @Nullable Integer effectiveGlobalMaxLocked() {
        return runtimeGlobalMax != null ? runtimeGlobalMax : config.globalMaxConcurrency();
    }

    private void clampFractionalLocked() {
        if (effectiveCeiling <= 0) {
            fractionalLimit = 0.0;
            return;
        }
        int floor = Math.min(config.minConcurrency(), effectiveCeiling);
        if (fractionalLimit > effectiveCeiling) {
            fractionalLimit = effectiveCeiling;
        } else if (fractionalLimit < floor) {
            fractionalLimit = floor;
        }
    }

    void wakeWaiting(ExtensionContext context) {
        List<String> toWake;
        lock.lock();
        try {
            toWake = drainWaitingLocked(context);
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
            return new ConcurrencySnapshot(
                limit,
                effectiveCeiling,
                config.minConcurrency(),
                effectiveMaxLocked(),
                inFlight,
                state,
                remaining,
                healthyCompletions,
                backpressureEvents,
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
        boolean batchesOnly;
        @Nullable Integer activeGlobalMax;
        lock.lock();
        try {
            batchesOnly = !config.shared() && anyBatchTopic;
            activeGlobalMax = effectiveGlobalMaxLocked();
        } finally {
            lock.unlock();
        }
        StringBuilder sb = new StringBuilder();
        sb.append("limit=").append(snap.currentLimit()).append('/').append(snap.effectiveCeiling());
        if (batchesOnly) {
            sb.append(" batches");
        }
        if (activeGlobalMax != null) {
            sb.append(" (global=").append(activeGlobalMax).append(", nodes=").append(snap.liveNodes()).append(')');
        }
        sb.append(", inFlight=").append(snap.inFlight());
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
        int required = Math.max(1, (int) Math.ceil(currentLimit * config.minUtilizationToGrow()));
        return inFlight >= required;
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
            if (floor == 0 || inFlight >= floor) {
                return false;
            }
        }
        Instant now = context != null ? context.clock().instant() : null;
        if (pauseUntil != null && now != null && now.isBefore(pauseUntil)) {
            return false;
        }
        int limit = effectiveLimitLocked();
        return limit > 0 && inFlight < limit;
    }

    private void addWaitingLocked(String topic, Instant now) {
        if (config.shared()) {
            Instant until = emptyCooldownUntil.get(topic);
            if (until != null) {
                if (now.isBefore(until)) {
                    return;
                }
                emptyCooldownUntil.remove(topic);
            }
        }
        waitingTopics.add(topic);
    }

    private List<String> drainWaitingWithWorkLocked(String excludeTopic) {
        if (waitingTopics.isEmpty() || foundWork.isEmpty()) {
            return List.of();
        }
        List<String> woken = new ArrayList<>();
        var it = waitingTopics.iterator();
        while (it.hasNext()) {
            String t = it.next();
            if (!t.equals(excludeTopic) && foundWork.contains(t)) {
                woken.add(t);
                it.remove();
            }
        }
        return woken;
    }

    private List<String> drainWaitingLocked(@Nullable ExtensionContext context) {
        if (waitingTopics.isEmpty()) {
            return List.of();
        }
        List<String> copy = List.copyOf(waitingTopics);
        waitingTopics.clear();
        if (config.shared()) {
            preferredTopics.addAll(copy);
            if (context != null) {
                Instant now = context.clock().instant();
                yieldSetAt = now;
                yieldUntilClock = now.plus(SHARED_YIELD_WINDOW);
            } else {
                yieldSetAt = null;
                yieldUntilClock = null;
            }
        }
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
