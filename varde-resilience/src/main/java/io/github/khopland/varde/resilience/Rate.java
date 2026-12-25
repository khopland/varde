package io.github.khopland.varde.resilience;

import java.time.Duration;

import io.github.khopland.varde.VardeAdmin.RateLimitOverride;

/**
 * How fast a token bucket fills and how much it holds.
 *
 * @param burstSet whether the burst was asked for, or else follows {@code permits}
 */
record Rate(int permits, Duration per, int burst, boolean burstSet) {

    /** A worker without tokens sleeps for about this long, if tokens come faster than that. */
    private static final double PACE_SECONDS = 0.05;
    private static final long MIN_WAIT_NANOS = 1_000_000L;

    static Rate of(int permits, Duration per) {
        return new Rate(permits, per, permits, false);
    }

    static Rate of(int permits, Duration per, int burst) {
        return new Rate(permits, per, burst, true);
    }

    Rate {
        ExtensionBuilder.atLeastOne(permits, "permits");
        ExtensionBuilder.atLeastOne(burst, "burst");
        if (ExtensionBuilder.positive(per, "per").compareTo(RateLimitOverride.MAX_PER) > 0) {
            throw new IllegalArgumentException("per must be at most " + RateLimitOverride.MAX_PER);
        }
    }

    Rate with(int newPermits, Duration newPer) {
        return burstSet ? of(newPermits, newPer, burst) : of(newPermits, newPer);
    }

    double perSecond() {
        return permits * 1e9 / per.toNanos();
    }

    /**
     * How long a worker that wants {@code maxTasks} should wait when there are {@code tokens}, less than one. With a high rate
     * it waits for a handful rather than for the next one, or it would claim a backlog task by task. It never waits until
     * the bucket is more than half full, so no token is lost.
     */
    Duration untilWorthwhile(double tokens, int maxTasks) {
        double worthwhile = Math.max(1.0, Math.min(maxTasks, Math.min(burst / 2.0, perSecond() * PACE_SECONDS)));
        double nanos = Math.ceil((worthwhile - tokens) * per.toNanos() / permits);
        return Duration.ofNanos(Math.max(MIN_WAIT_NANOS, (long) nanos));
    }

    /** For people, such as {@code 100 per 1s, burst 20}. */
    String describe() {
        return permits + " per " + describe(per) + ", burst " + burst;
    }

    private static String describe(Duration d) {
        long ms = d.toMillis();
        if (d.toNanos() % 1_000_000L != 0) {
            return d.toString();
        }
        if (ms % 3_600_000L == 0) {
            return ms / 3_600_000L + "h";
        }
        if (ms % 60_000L == 0) {
            return ms / 60_000L + "m";
        }
        return ms % 1_000L == 0 ? ms / 1_000L + "s" : ms + "ms";
    }
}
