package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.PoolUsage;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Evaluates {@link ExtensionContext#poolUsage()} against a {@link PoolHeadroom} policy with
 * hysteresis, full-pool wait-spike sensitivity, rate-limited transition logging, and a
 * sustained-shedding trickle safety valve.
 */
final class PoolHeadroomGuard {

    private static final Logger log = LoggerFactory.getLogger(PoolHeadroomGuard.class);
    private static final Duration SUSTAINED_WARN_INTERVAL = Duration.ofSeconds(30);
    private static final Duration TRANSITION_WARN_INTERVAL = Duration.ofSeconds(30);

    record Assessment(
        boolean shedding,
        boolean recovered,
        boolean trickleAllowed,
        @Nullable PoolUsage usage,
        String reason,
        long shedTransitions
    ) {}

    private final String ownerName;
    private final PoolHeadroom policy;
    private final ReentrantLock lock = new ReentrantLock();

    private boolean shedding;
    private boolean warnedUnavailable;
    private @Nullable Instant sheddingSince;
    private @Nullable Instant lastSustainedWarnAt;
    private @Nullable Instant lastTransitionWarnAt;
    private boolean currentEpisodeLogged;
    private long suppressedTransitionWarns;
    private @Nullable PoolUsage lastUsage;
    private String lastReason = "not yet sampled";
    private long shedTransitions;

    PoolHeadroomGuard(String ownerName, PoolHeadroom policy) {
        this.ownerName = ownerName;
        this.policy = policy;
    }

    PoolHeadroom policy() {
        return policy;
    }

    void reset() {
        lock.lock();
        try {
            shedding = false;
            warnedUnavailable = false;
            sheddingSince = null;
            lastSustainedWarnAt = null;
            lastTransitionWarnAt = null;
            currentEpisodeLogged = false;
            suppressedTransitionWarns = 0L;
            lastUsage = null;
            lastReason = "not yet sampled";
            shedTransitions = 0L;
        } finally {
            lock.unlock();
        }
    }

    boolean isShedding() {
        lock.lock();
        try {
            return shedding;
        } finally {
            lock.unlock();
        }
    }

    /** Pure read of the last evaluated state; never queries the pool or triggers side effects. */
    Assessment lastAssessment() {
        lock.lock();
        try {
            return new Assessment(shedding, false, false, lastUsage, lastReason, shedTransitions);
        } finally {
            lock.unlock();
        }
    }

    Assessment evaluate(ExtensionContext context) {
        Optional<PoolUsage> sample = context.poolUsage();
        Instant now = context.clock().instant();
        String enterWarn = null;
        String enterDebug = null;
        String exitInfo = null;
        String exitDebug = null;
        String sustainedLog = null;
        boolean logUnavailable = false;

        Assessment result;
        lock.lock();
        try {
            if (sample.isEmpty()) {
                boolean wasShedding = shedding;
                if (wasShedding) {
                    if (currentEpisodeLogged) {
                        exitInfo = "pool metrics became unavailable";
                    } else {
                        exitDebug = "pool metrics became unavailable";
                    }
                }
                if (!warnedUnavailable) {
                    warnedUnavailable = true;
                    logUnavailable = true;
                }
                shedding = false;
                sheddingSince = null;
                lastSustainedWarnAt = null;
                currentEpisodeLogged = false;
                lastUsage = null;
                lastReason = "unavailable";
                result = new Assessment(false, wasShedding, false, null, lastReason, shedTransitions);
            } else {
                PoolUsage usage = sample.get();
                lastUsage = usage;
                double util = usage.utilization();
                boolean poolFull = usage.openConnections() >= usage.maximumSize();
                // Ignore waiting threads while a cold pool is still growing open connections
                boolean threadsWaiting = poolFull && usage.threadsAwaitingConnection() > 0;
                boolean waitSpike = usage.longestWait().compareTo(policy.maxWait()) >= 0;
                boolean waitPressure = threadsWaiting || waitSpike;
                boolean highUtil = util >= policy.maxUtilization();
                boolean belowResume = util <= policy.resumeUtilization();

                boolean wasShedding = shedding;
                if (!shedding) {
                    if (highUtil || waitPressure) {
                        shedding = true;
                        sheddingSince = now;
                        lastSustainedWarnAt = now;
                        shedTransitions++;
                    }
                } else if (belowResume && !waitPressure) {
                    shedding = false;
                }

                boolean recovered = wasShedding && !shedding;
                lastReason = describeReason(shedding, usage, threadsWaiting, waitSpike, highUtil);

                boolean trickleAllowed = false;
                if (!wasShedding && shedding) {
                    boolean allowedToWarn = lastTransitionWarnAt == null
                        || nonNegative(lastTransitionWarnAt, now).compareTo(TRANSITION_WARN_INTERVAL) >= 0;
                    if (allowedToWarn) {
                        long suppressed = suppressedTransitionWarns;
                        suppressedTransitionWarns = 0L;
                        lastTransitionWarnAt = now;
                        currentEpisodeLogged = true;
                        enterWarn = lastReason + " (" + formatUsage(usage) + ")"
                            + (suppressed > 0 ? " [" + suppressed + " earlier transitions suppressed]" : "");
                    } else {
                        suppressedTransitionWarns++;
                        currentEpisodeLogged = false;
                        enterDebug = lastReason + " (" + formatUsage(usage) + ")";
                    }
                } else if (recovered) {
                    Duration shedFor = sheddingSince != null ? nonNegative(sheddingSince, now) : Duration.ZERO;
                    String msg = "cleared after " + shedFor.toMillis() + "ms (" + formatUsage(usage) + ")";
                    if (currentEpisodeLogged) {
                        exitInfo = msg;
                    } else {
                        exitDebug = msg;
                    }
                    sheddingSince = null;
                    lastSustainedWarnAt = null;
                    currentEpisodeLogged = false;
                } else if (shedding && sheddingSince != null) {
                    Duration shedFor = nonNegative(sheddingSince, now);
                    if (policy.maxShedDuration().isPositive()
                            && shedFor.compareTo(policy.maxShedDuration()) >= 0
                            && !threadsWaiting) {
                        trickleAllowed = true;
                    }
                    if (lastSustainedWarnAt != null
                            && nonNegative(lastSustainedWarnAt, now).compareTo(SUSTAINED_WARN_INTERVAL) >= 0) {
                        lastSustainedWarnAt = now;
                        currentEpisodeLogged = true;
                        sustainedLog = "shedding for " + shedFor.toSeconds() + "s: " + lastReason
                            + (trickleAllowed ? " (trickle floor=1 active)" : "");
                    }
                }

                result = new Assessment(shedding, recovered, trickleAllowed, usage, lastReason, shedTransitions);
            }
        } finally {
            lock.unlock();
        }

        if (logUnavailable) {
            log.warn("Pool headroom protection '{}' cannot inspect pool metrics (DataSource is unpooled or not "
                + "HikariCP/Agroal with metrics enabled); pool shedding is inactive", ownerName);
        }
        if (enterWarn != null) {
            log.warn("Pool headroom protection '{}' engaged shedding: {}", ownerName, enterWarn);
        } else if (enterDebug != null) {
            log.debug("Pool headroom protection '{}' engaged shedding: {}", ownerName, enterDebug);
        }
        if (exitInfo != null) {
            log.info("Pool headroom protection '{}' {}: {}", ownerName, exitInfo, result.reason());
        } else if (exitDebug != null) {
            log.debug("Pool headroom protection '{}' {}: {}", ownerName, exitDebug, result.reason());
        }
        if (sustainedLog != null) {
            log.warn("Pool headroom protection '{}' {}", ownerName, sustainedLog);
        }
        return result;
    }

    private String describeReason(
        boolean activeShedding,
        PoolUsage usage,
        boolean threadsWaiting,
        boolean waitSpike,
        boolean highUtil
    ) {
        if (!activeShedding) {
            return String.format(Locale.ROOT, "healthy (%.0f%% <= %.0f%%)",
                usage.utilization() * 100.0, policy.maxUtilization() * 100.0);
        }
        if (threadsWaiting) {
            return String.format(Locale.ROOT, "%d thread(s) awaiting connection on full pool (%.0f%% active)",
                usage.threadsAwaitingConnection(), usage.utilization() * 100.0);
        }
        if (waitSpike) {
            return String.format(Locale.ROOT, "connection wait %dms >= %dms (%.0f%% active)",
                usage.longestWait().toMillis(), policy.maxWait().toMillis(), usage.utilization() * 100.0);
        }
        if (highUtil) {
            return String.format(Locale.ROOT, "utilization %.0f%% >= %.0f%%",
                usage.utilization() * 100.0, policy.maxUtilization() * 100.0);
        }
        return String.format(Locale.ROOT, "hysteresis %.0f%% > resume %.0f%%",
            usage.utilization() * 100.0, policy.resumeUtilization() * 100.0);
    }

    private static Duration nonNegative(Instant start, Instant end) {
        Duration d = Duration.between(start, end);
        return d.isNegative() ? Duration.ZERO : d;
    }

    static String formatUsage(@Nullable PoolUsage usage) {
        if (usage == null) {
            return "unavailable";
        }
        String waitPart = usage.longestWait().isZero()
            ? ""
            : ", wait=" + usage.longestWait().toMillis() + "ms";
        return String.format(Locale.ROOT, "%d/%d active (%.0f%%, %d waiting%s)",
            usage.activeConnections(), usage.maximumSize(), usage.utilization() * 100.0,
            usage.threadsAwaitingConnection(), waitPart);
    }
}
