package io.github.khopland.varde.engine;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Where the next claim on a FIFO topic starts. Tasks that finished stay in the index until a vacuum, so a claim that
 * always began at the front would pass all of them. Tasks can still turn up behind the cursor, when a retry is due or a
 * transaction commits late, so now and then a claim starts over.
 */
final class FifoCursor {

    private static final long START = Long.MIN_VALUE;
    static final long START_OVER_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final LongSupplier nanoTime;
    private long position = START;
    /** Higher-priority band seen on the last claim, so a single stray task does not move the cursor while sustained work does. */
    private long pendingBand = Long.MIN_VALUE;
    private long startOverAt;
    private long startedOver;

    FifoCursor() {
        this(System::nanoTime);
    }

    FifoCursor(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        startOver();
    }

    /** Where a task stands in line, as the index run_queue_ready_idx has it. */
    private static long position(ClaimedRow row) {
        return row.taskId() - ((long) row.priority() << 47);
    }

    /** The cursor for a claim. */
    synchronized long next() {
        long now = nanoTime.getAsLong();
        if (now - startOverAt >= 0) {
            startedOver = now;
            startOverAt = now + START_OVER_NANOS;
            return START;
        }
        return position;
    }

    /** Takes in what a claim found. Returns whether tasks may be left that it did not look at. */
    synchronized boolean claimed(long from, List<ClaimedRow> rows, int limit) {
        long now = nanoTime.getAsLong();
        if (from == START) {
            // A claim that takes long to start over does it less often
            startOverAt = now + Math.max(START_OVER_NANOS, 10 * (now - startedOver));
        }
        if (!rows.isEmpty() && from <= position) { // or else another claim found tasks that this one passed by
            ClaimedRow last = rows.getFirst();
            for (ClaimedRow row : rows) {
                last = position(row) > position(last) ? row : last;
            }
            long reached = position(last);
            long reachedBand = reached >> 47;
            long positionBand = position >> 47;
            if (position != START && reachedBand < positionBand) {
                // Claim landed in a strictly higher-priority band than the cursor.
                // One stray task leaves the cursor intact; a second consecutive claim in that band
                // (a higher-priority burst or normal traffic after a negative-priority dip) moves it there.
                if (reachedBand == pendingBand) {
                    position = reached;
                    pendingBand = Long.MIN_VALUE;
                } else {
                    pendingBand = reachedBand;
                }
            } else {
                pendingBand = Long.MIN_VALUE;
                if (from == START && rows.size() == limit && reached < position && reachedBand == positionBand) {
                    position = reached;
                } else {
                    position = Math.max(position, reached);
                }
            }
        }
        return from != START;
    }

    final synchronized void startOver() {
        startOverAt = nanoTime.getAsLong();
    }
}
