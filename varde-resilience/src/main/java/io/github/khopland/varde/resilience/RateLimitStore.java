package io.github.khopland.varde.resilience;

import java.util.List;

import io.github.khopland.varde.extension.ClaimGate;

/**
 * Where a {@link RateLimit} keeps its token buckets: in memory on this node, or in Postgres across the cluster with
 * {@link RateLimit.Builder#acrossNodes()}. A key is a topic, or {@code ""} for a shared bucket.
 */
interface RateLimitStore {

    /** Takes up to {@code maxTasks} tokens for a claim on {@code topic}, or defers it until the next is due. */
    ClaimGate.ClaimPermit take(String key, String topic, int maxTasks);

    /** Gives back the tokens a claim did not use and wakes the workers that can use them. */
    void refund(String key, String topic, int unused, boolean claimedNothing);

    /** Whole tokens available now. */
    int available(String key);

    /** The keys this node has used, sorted, for diagnostics. */
    List<String> keys();

    /** Credits the time up to now at the current rate, before the rate changes. */
    void creditElapsed();

    /** Forgets every bucket, so they start full on the engine clock. */
    void reset();
}
