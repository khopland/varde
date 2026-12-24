package io.github.khopland.varde.engine;

import io.github.khopland.varde.engine.TaskStore.Claim;
import io.github.khopland.varde.engine.TaskStore.Committed;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Where the next claim on a SINGULAR or FAIR topic looks. Claims visit the keys in turn, and pass the tasks that finished
 * until a vacuum removes them. When none can, because a transaction somewhere stays open, there are soon so many that every
 * claim takes long. Most claims then leave out what is older than the oldest task that was ready, which they can do without
 * a look at the table. Tasks can still turn up behind it, when a retry is due or a transaction commits late, so now and
 * then a claim looks at all.
 */
final class KeyedCursor {

    /** Claims leave nothing out after this. */
    static final long ALL = Long.MIN_VALUE;

    /** Claims are slow when so many in a row took this long. One alone may have waited for the disk. */
    private static final int SLOW_CLAIMS = 3;
    private static final long SLOW_NANOS = TimeUnit.MILLISECONDS.toNanos(20);
    /** Claims look at all this seldom when they are slow, or even less, so that it takes at most a tenth of the time. */
    private static final long LOOK_AT_ALL_NANOS = TimeUnit.SECONDS.toNanos(1);
    /** Ids are given out before the push commits. Nothing is left out that is newer than the ids claimed this long ago. */
    private static final long LAG_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final LongSupplier nanoTime;

    /** The last key that a claim visited. While claims are slow, those that look at all go on from one of their own. */
    private String key = "";
    private String keyOfAll = "";
    private int slowClaims;
    private long after = ALL;
    private long lookAtAllAt;
    private long pollStarted;

    private long newestClaimed = ALL;
    private long newestAtSample = ALL;
    private long newestBeforeLag = ALL;
    private long sampledAt;

    KeyedCursor() {
        this(System::nanoTime);
    }

    KeyedCursor(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.sampledAt = nanoTime.getAsLong();
    }

    /** Completes a claim with where it starts and what it leaves out. */
    synchronized Claim next(Claim claim) {
        if (!isSlow()) {
            return claim.from(key, ALL, null);
        }
        if (startsWithAll()) {
            return claim.from(keyOfAll, ALL, after);
        }
        return claim.from(key, after, null);
    }

    /** Takes in what a claim found. Returns whether tasks may be left that it did not look at. */
    synchronized boolean claimed(Claim claim, Committed committed) {
        long now = nanoTime.getAsLong();
        committed.claimed().forEach(row -> newestClaimed = Math.max(newestClaimed, row.taskId()));
        if (now - sampledAt >= LAG_NANOS) {
            newestBeforeLag = newestAtSample;
            newestAtSample = newestClaimed;
            sampledAt = now;
        }
        long took = committed.tookNanos();
        if (claim.oldestAfter() != null) {
            keyOfAll = committed.cursor();
            if (took < SLOW_NANOS && claim.cursor().isEmpty() && committed.wrapped()) {
                slowClaims = 0; // it went by all there is, so the next ones are as fast
                after = ALL;
            } else {
                after = Math.min(committed.oldest() != null ? committed.oldest() - 1 : Long.MAX_VALUE, newestBeforeLag);
                lookAtAllAfter(now, took);
            }
            return false;
        }
        key = committed.cursor();
        if (claim.after() == ALL && !isSlow()) {
            slowClaims = took < SLOW_NANOS ? 0 : slowClaims + 1;
            lookAtAllAt = now;
            keyOfAll = "";
        }
        return claim.after() != ALL;
    }

    /** After which task a poll is to look. */
    synchronized long startPoll() {
        pollStarted = nanoTime.getAsLong();
        return isSlow() && !startsWithAll() ? after : ALL;
    }

    synchronized void polled(long from, boolean found) {
        if (isSlow() && from == ALL) {
            long now = nanoTime.getAsLong();
            if (found) {
                lookAtAllAt = now; // it may be a task that other claims leave out
            } else {
                lookAtAllAfter(now, now - pollStarted);
            }
        }
    }

    /** How long a claim that left something out has to wait for the next one that looks at all. */
    synchronized long nanosUntilAll() {
        return Math.max(0, lookAtAllAt - nanoTime.getAsLong());
    }

    private boolean isSlow() {
        return slowClaims >= SLOW_CLAIMS;
    }

    /** Whether it is time to look at all. If so, the others don't until this one is back, or for a while if it fails. */
    private boolean startsWithAll() {
        long now = nanoTime.getAsLong();
        if (now - lookAtAllAt < 0) {
            return false;
        }
        lookAtAllAt = now + 10 * LOOK_AT_ALL_NANOS;
        return true;
    }

    private void lookAtAllAfter(long now, long took) {
        lookAtAllAt = now + Math.max(LOOK_AT_ALL_NANOS, 10 * took);
    }
}
