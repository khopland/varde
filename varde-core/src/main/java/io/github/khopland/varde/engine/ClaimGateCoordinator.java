package io.github.khopland.varde.engine;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.extension.ClaimGate;

import org.jspecify.annotations.Nullable;

/** A topic's {@link ClaimGate}s, asked in order before each claim and told in reverse order afterwards. */
final class ClaimGateCoordinator {

    private final List<ClaimGate> gates;
    private final String topicName;

    ClaimGateCoordinator(List<ClaimGate> gates, String topicName) {
        this.gates = gates;
        this.topicName = topicName;
    }

    Grant refused(Duration delay) {
        return new Grant(new int[0], 0, 0, delay);
    }

    /**
     * Permits from the gates for one claim: either a narrowed {@code limit} that the caller must
     * {@link #release} with the number of rows it actually claimed, or a {@code deferDelay} (every gate
     * that allowed has already been unwound).
     */
    final class Grant {
        private final int[] granted;
        private final int acquired;
        private final int limit;
        private final @Nullable Duration deferDelay;
        private boolean released;

        private Grant(int[] granted, int acquired, int limit, @Nullable Duration deferDelay) {
            this.granted = granted;
            this.acquired = acquired;
            this.limit = limit;
            this.deferDelay = deferDelay;
        }

        int limit() {
            return limit;
        }

        @Nullable Duration deferDelay() {
            return deferDelay;
        }

        /** Calls {@link ClaimGate#afterClaim} on every gate that allowed, once. */
        void release(int claimed) {
            if (!released) {
                released = true;
                unwind(granted, acquired, claimed);
            }
        }
    }

    /** Runs every gate's {@link ClaimGate#beforeClaim} in order for a claim of up to {@code limit} tasks. */
    Grant acquire(int limit) {
        int gateCount = gates.size();
        int[] granted = new int[gateCount];
        int acquiredCount = 0;
        int effectiveLimit = limit;
        Duration deferDelay = null;
        try {
            for (int i = 0; i < gateCount; i++) {
                ClaimGate.ClaimPermit permit = Objects.requireNonNull(
                    gates.get(i).beforeClaim(effectiveLimit),
                    "ClaimGate.beforeClaim returned null"
                );
                switch (permit) {
                    case ClaimGate.ClaimPermit.Allow a -> {
                        int clamped = Math.min(a.maxTasks(), effectiveLimit);
                        granted[i] = clamped;
                        acquiredCount = i + 1;
                        effectiveLimit = clamped;
                    }
                    case ClaimGate.ClaimPermit.Defer d -> deferDelay = d.delay();
                }
                if (deferDelay != null) {
                    break;
                }
            }
        } catch (Throwable t) {
            unwind(granted, acquiredCount, 0);
            throw t;
        }
        if (deferDelay != null) {
            unwind(granted, acquiredCount, 0);
            return new Grant(granted, 0, 0, deferDelay);
        }
        return new Grant(granted, acquiredCount, effectiveLimit, null);
    }

    private void unwind(int[] granted, int acquiredCount, int claimed) {
        for (int i = acquiredCount - 1; i >= 0; i--) {
            try {
                gates.get(i).afterClaim(granted[i], claimed);
            } catch (Throwable t) {
                callbackFailed("afterClaim", t);
            }
        }
    }

    /** Tells every gate, in reverse order, that a batch of {@code claimed} tasks finished. */
    void batchFinished(int claimed) {
        for (int i = gates.size() - 1; i >= 0; i--) {
            try {
                gates.get(i).onBatchFinished(claimed);
            } catch (Throwable t) {
                callbackFailed("onBatchFinished", t);
            }
        }
    }

    private void callbackFailed(String callback, Throwable t) {
        if (EngineSupport.isFatalError(t)) {
            throw (Error) t;
        }
        VardeEngine.log.warn("ClaimGate.{} failed on topic {}: {}", callback, topicName, t.getMessage());
    }
}
