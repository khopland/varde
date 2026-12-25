package io.github.khopland.varde.resilience;

import java.util.List;
import java.util.Set;

import io.github.khopland.varde.extension.ClaimGate.ClaimPermit;

/**
 * Where a {@link RateLimit} keeps its token buckets: in memory on this node, or in Postgres for all nodes. A key is a topic,
 * or {@link RateLimit#SHARED}.
 */
interface TokenBuckets {

    /** Takes up to {@code maxTasks} tokens for a claim on {@code topic}, or tells how long to wait for some. */
    ClaimPermit take(String key, String topic, int maxTasks);

    /**
     * Puts back the tokens that a claim did not use, and returns the topics with workers to wake: those sleep until the next
     * token is due, which may be long after these came back. A topic that {@code claimedNothing} has no work for its other
     * workers either, so it is left out: waking it would only start the same empty claim again.
     */
    Set<String> refund(String key, String topic, int unused, boolean claimedNothing);

    /** Whole tokens available now. */
    int available(String key);

    /** The keys this node has used, sorted. */
    List<String> keys();

    /** Fills the buckets up to now, before the rate changes. */
    void fill();
}
