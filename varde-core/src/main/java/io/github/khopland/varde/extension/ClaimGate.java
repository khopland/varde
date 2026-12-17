package io.github.khopland.varde.extension;

import java.time.Duration;
import java.util.Objects;

/**
 * Pre-claim gate attached to a single topic's workers.
 *
 * <p>Evaluated on worker threads before querying Postgres so extensions (such as per-topic rate
 * limiters and circuit breakers) can throttle, cap batch size, or pause claiming without causing
 * database churn or conflicting with manual operator pauses.
 *
 * <p>When multiple gates apply to a topic, they run in registration order and each {@link ClaimPermit.Allow}
 * narrows {@code maxTasks} for downstream gates. The first {@link ClaimPermit.Defer} short-circuits
 * the chain, and every earlier gate that allowed is unwound with {@link #afterClaim(int, int) afterClaim(allowed, 0)}.
 */
public interface ClaimGate {

    /**
     * Evaluates whether a worker may claim tasks from Postgres right now.
     *
     * @param maxTasks maximum tasks the worker (and any earlier gates) will attempt to claim ({@code >= 1})
     * @return {@link ClaimPermit#allow(int)} to proceed (clamped to {@code 1..maxTasks}), or
     *         {@link ClaimPermit#defer(Duration)} to skip claiming and sleep until the delay elapses
     *         or the topic is woken via {@link ExtensionContext#wakeTopic(String)}
     */
    ClaimPermit beforeClaim(int maxTasks);

    /**
     * Always invoked once for every {@link ClaimPermit.Allow} returned by {@link #beforeClaim(int)},
     * in reverse gate order—including when a downstream gate defers, Postgres returns fewer rows
     * than allowed (or zero), or the claim query throws.
     *
     * <p>Token-bucket rate limiters can refund {@code allowed - claimed} unused permits here, and
     * half-open circuit breakers can release an unused probe slot when {@code claimed == 0}.
     *
     * @param allowed the effective permit count granted by this gate (clamped to {@code 1..maxTasks})
     * @param claimed the number of rows actually claimed from Postgres ({@code 0..allowed})
     */
    default void afterClaim(int allowed, int claimed) {}

    /**
     * Invoked in reverse gate order when claimed tasks have finished executing (including tasks whose
     * payload failed to decode before reaching a handler), right before their decisions are committed
     * and the next batch may be prefetched.
     *
     * <p>Usually called once per claimed batch. When some tasks of a batch run longer than the others, it
     * is called for each group that is committed; the counts add up to the number of claimed tasks.
     *
     * <p>Resource-bounding extensions can release any remaining claim-scoped permits here without
     * leaking them on decode failures.
     *
     * @param claimed the number of claimed tasks that finished ({@code >= 1})
     */
    default void onBatchFinished(int claimed) {}

    /** Result of {@link ClaimGate#beforeClaim(int)}. */
    sealed interface ClaimPermit permits ClaimPermit.Allow, ClaimPermit.Defer {

        /** Permits claiming up to {@code maxTasks} tasks (clamped to the worker's limit). */
        static ClaimPermit allow(int maxTasks) {
            return new Allow(maxTasks);
        }

        /** Skips claiming and sleeps for up to {@code delay} unless woken earlier. */
        static ClaimPermit defer(Duration delay) {
            return new Defer(delay);
        }

        record Allow(int maxTasks) implements ClaimPermit {
            public Allow {
                if (maxTasks < 1) {
                    throw new IllegalArgumentException("maxTasks must be >= 1");
                }
            }
        }

        record Defer(Duration delay) implements ClaimPermit {
            public Defer {
                Objects.requireNonNull(delay, "delay");
                if (delay.isNegative()) {
                    throw new IllegalArgumentException("delay must be >= 0");
                }
            }
        }
    }
}
