package io.github.khopland.varde.concurrency;

import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.PoolUsage;

import org.jspecify.annotations.Nullable;

/**
 * Evaluates {@link ExtensionContext#poolUsage()} against a {@link PoolHeadroom} policy with
 * hysteresis and wait-spike sensitivity.
 */
final class PoolHeadroomGuard {

    record Assessment(
        boolean shedding,
        boolean recovered,
        @Nullable PoolUsage usage,
        String reason
    ) {}

    private final PoolHeadroom policy;
    private final ReentrantLock lock = new ReentrantLock();

    private boolean shedding;
    private @Nullable PoolUsage lastUsage;
    private String lastReason = "not yet sampled";

    PoolHeadroomGuard(PoolHeadroom policy) {
        this.policy = policy;
    }

    PoolHeadroom policy() {
        return policy;
    }

    void reset() {
        lock.lock();
        try {
            shedding = false;
            lastUsage = null;
            lastReason = "not yet sampled";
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

    Assessment lastAssessment() {
        lock.lock();
        try {
            return new Assessment(shedding, false, lastUsage, lastReason);
        } finally {
            lock.unlock();
        }
    }

    Assessment evaluate(ExtensionContext context) {
        Optional<PoolUsage> sample = context.poolUsage();
        lock.lock();
        try {
            if (sample.isEmpty()) {
                boolean wasShedding = shedding;
                shedding = false;
                lastUsage = null;
                lastReason = "unavailable";
                return new Assessment(false, wasShedding, null, lastReason);
            }
            PoolUsage usage = sample.get();
            lastUsage = usage;
            double util = usage.utilization();
            boolean threadsWaiting = usage.threadsAwaitingConnection() > 0;
            boolean waitSpike = usage.longestWait().compareTo(policy.maxWait()) >= 0;
            boolean waitPressure = threadsWaiting || waitSpike;
            boolean highUtil = util >= policy.maxUtilization();
            boolean belowResume = util <= policy.resumeUtilization();

            boolean wasShedding = shedding;
            if (!shedding) {
                if (highUtil || waitPressure) {
                    shedding = true;
                }
            } else if (belowResume && !waitPressure) {
                shedding = false;
            }
            boolean recovered = wasShedding && !shedding;
            lastReason = describeReason(shedding, usage, threadsWaiting, waitSpike, highUtil);
            return new Assessment(shedding, recovered, usage, lastReason);
        } finally {
            lock.unlock();
        }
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
            return String.format(Locale.ROOT, "%d thread(s) awaiting connection (%.0f%% active)",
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
