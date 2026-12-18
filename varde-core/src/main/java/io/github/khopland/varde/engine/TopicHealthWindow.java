package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;

/**
 * Lightweight fixed-bucket rolling window tracking local committed successes and failures for a topic
 * with {@link io.github.khopland.varde.TopicHealthPolicy#maxFailureRate()} enabled.
 *
 * <p>Because Varde's default {@link io.github.khopland.varde.Retention} keeps zero rows for succeeded tasks,
 * {@code varde.task_outcome} alone may report zero successes on healthy topics. Combining this local window
 * with DB {@code outcomeCounts} and {@code queueSnapshots} ensures failure-rate checks work out of the box
 * regardless of retention settings.
 */
final class TopicHealthWindow {

    private static final int BUCKETS = 60;

    private final long windowMillis;
    private final long bucketMillis;
    private final long[] bucketIndex = new long[BUCKETS];
    private final long[] succeeded = new long[BUCKETS];
    private final long[] failed = new long[BUCKETS];

    TopicHealthWindow(Duration window) {
        this.windowMillis = Math.max(1L, window.toMillis());
        this.bucketMillis = Math.max(1L, (this.windowMillis + BUCKETS - 1) / BUCKETS);
        for (int i = 0; i < BUCKETS; i++) {
            bucketIndex[i] = Long.MIN_VALUE;
        }
    }

    synchronized void record(Instant now, long succeededDelta, long failedDelta) {
        if (succeededDelta <= 0 && failedDelta <= 0) {
            return;
        }
        long idx = Math.floorDiv(now.toEpochMilli(), bucketMillis);
        int slot = Math.floorMod(idx, BUCKETS);
        if (bucketIndex[slot] != idx) {
            bucketIndex[slot] = idx;
            succeeded[slot] = 0L;
            failed[slot] = 0L;
        }
        succeeded[slot] += succeededDelta;
        failed[slot] += failedDelta;
    }

    synchronized Counts snapshot(Instant now) {
        long nowIdx = Math.floorDiv(now.toEpochMilli(), bucketMillis);
        long oldestIncludedIdx = Math.floorDiv(now.toEpochMilli() - windowMillis, bucketMillis);
        long ok = 0L;
        long fail = 0L;
        for (int i = 0; i < BUCKETS; i++) {
            long idx = bucketIndex[i];
            if (idx >= oldestIncludedIdx && idx <= nowIdx) {
                ok += succeeded[i];
                fail += failed[i];
            }
        }
        return new Counts(ok, fail);
    }

    record Counts(long succeeded, long failed) {
        static final Counts ZERO = new Counts(0L, 0L);
    }
}
