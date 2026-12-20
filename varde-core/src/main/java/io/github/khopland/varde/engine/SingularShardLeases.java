package io.github.khopland.varde.engine;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Tracks leased shards, their epochs, and currently in-flight shards for one {@code (topicId, nodeId)} pair.
 * {@code busyMask} guarantees at most one 1-RTT statement on this node operates on a given shard at a time,
 * while {@code varde.singular_shard} row locks ({@code FOR SHARE} vs {@code FOR UPDATE}) plus monotonic
 * {@code epoch} fencing serialize against cross-node steals and explicit-tx claims under
 * {@code READ COMMITTED}.
 *
 * <p>An epoch in {@code ownedMask} is trusted: no statement of this node can still be running on the shard
 * except the one that has it checked out. Renewing a trusted lease keeps its epoch. A lease is evicted when
 * its statement failed (the server may still execute it) or found another epoch or owner, and re-acquiring
 * it always bumps the epoch.
 */
final class SingularShardLeases {

    static final long SHARD_RENEW_INTERVAL_NANOS = 5_000_000_000L;
    static final long STEAL_COOLDOWN_NANOS = 200_000_000L;

    /** The shards one statement has checked out, with the epochs it must present. */
    @SuppressWarnings("ArrayRecordComponent")
    record Checkout(long mask, Short[] shards, Long[] epochs) {
        static final Checkout EMPTY = new Checkout(0L, new Short[0], new Long[0]);

        boolean isEmpty() {
            return mask == 0L;
        }
    }

    final ReentrantLock renewLock = new ReentrantLock();
    private final long[] epochs = new long[64];
    private long ownedMask;
    private long busyMask;
    private long renewAtNanos;
    private long leasedAtNanos;
    private long stealCooldownUntilNanos;
    private long lastOffsetMicros;
    private int cursor;

    synchronized boolean canSteal(long offsetMicros) {
        return ownedMask != -1L
            && (offsetMicros != lastOffsetMicros
                || stealCooldownUntilNanos == 0L
                || System.nanoTime() - stealCooldownUntilNanos >= 0L);
    }

    synchronized void recordEmptySteal() {
        this.stealCooldownUntilNanos = System.nanoTime() + STEAL_COOLDOWN_NANOS;
    }

    synchronized void clearStealCooldown() {
        this.stealCooldownUntilNanos = 0L;
    }

    synchronized long snapshotOwned() {
        return ownedMask;
    }

    synchronized boolean needsRenew(long offsetMicros) {
        return ownedMask == 0L || offsetMicros != lastOffsetMicros || System.nanoTime() - renewAtNanos >= 0L;
    }

    /**
     * True while the leases of the last acquisition still run long enough to go on claiming with them, so a
     * renewal may be left to whoever is already renewing. Never true right after a clock move, which may
     * have expired them.
     */
    synchronized boolean comfortablyLeased(long offsetMicros) {
        return ownedMask != 0L
            && offsetMicros == lastOffsetMicros
            && System.nanoTime() - leasedAtNanos < 2 * SHARD_RENEW_INTERVAL_NANOS;
    }

    /** The trusted epoch per shard, {@code -1} for shards this node does not trust. */
    synchronized Long[] trustedEpochs() {
        Long[] out = new Long[64];
        for (int s = 0; s < 64; s++) {
            out[s] = (ownedMask & (1L << s)) != 0L ? epochs[s] : -1L;
        }
        return out;
    }

    synchronized long updateOwned(Short[] shards, Long[] newEpochs, long offsetMicros) {
        long newOwned = 0L;
        boolean evictedMeanwhile = false;
        int len = Math.min(shards.length, newEpochs.length);
        for (int i = 0; i < len; i++) {
            int s = shards[i] & 63;
            long bit = 1L << s;
            if ((ownedMask & bit) == 0L && epochs[s] == newEpochs[i]) {
                // Evicted while the renewal ran, which kept the epoch of the lost statement
                evictedMeanwhile = true;
                continue;
            }
            newOwned |= bit;
            epochs[s] = newEpochs[i];
        }
        this.ownedMask = newOwned;
        this.lastOffsetMicros = offsetMicros;
        long now = System.nanoTime();
        this.leasedAtNanos = now;
        this.renewAtNanos = now + (evictedMeanwhile ? 0L : SHARD_RENEW_INTERVAL_NANOS);
        return newOwned;
    }

    synchronized Checkout tryCheckoutShards(int maxCount) {
        long avail = ownedMask & ~busyMask;
        if (avail == 0L || maxCount <= 0) {
            return Checkout.EMPTY;
        }
        long picked = 0L;
        int count = 0;
        int c = cursor;
        for (int step = 0; step < 64 && count < maxCount; step++) {
            int s = (c + step) & 63;
            long bit = 1L << s;
            if ((avail & bit) != 0L) {
                picked |= bit;
                count++;
                cursor = (s + 1) & 63;
            }
        }
        busyMask |= picked;
        return snapshotCheckout(picked);
    }

    synchronized Checkout tryCheckoutAllFree(long excludeMask) {
        long avail = ownedMask & ~busyMask & ~excludeMask;
        if (avail == 0L) {
            return Checkout.EMPTY;
        }
        busyMask |= avail;
        return snapshotCheckout(avail);
    }

    private Checkout snapshotCheckout(long mask) {
        int n = Long.bitCount(mask);
        Short[] sArr = new Short[n];
        Long[] eArr = new Long[n];
        long m = mask;
        int i = 0;
        while (m != 0L) {
            int s = Long.numberOfTrailingZeros(m);
            sArr[i] = (short) s;
            eArr[i] = epochs[s];
            i++;
            m &= m - 1L;
        }
        return new Checkout(mask, sArr, eArr);
    }

    /** Ends a checkout and evicts the shards not in {@code confirmedOwnedMask}; the next claim re-acquires them. */
    synchronized void releaseShards(Checkout checkout, long confirmedOwnedMask) {
        if (checkout.mask == 0L) {
            return;
        }
        busyMask &= ~checkout.mask;
        long lost = checkout.mask & ~confirmedOwnedMask;
        if (lost != 0L) {
            for (int i = 0; i < checkout.shards.length; i++) {
                int s = checkout.shards[i] & 63;
                long bit = 1L << s;
                if ((lost & bit) != 0L && epochs[s] == checkout.epochs[i]) {
                    ownedMask &= ~bit;
                    renewAtNanos = System.nanoTime();
                }
            }
        }
    }
}
