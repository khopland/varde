package io.github.khopland.varde.engine;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;

/**
 * Interrupts a batch's handles when its deadline passes, with a timer of its own. Only batches with a deadline of
 * at most {@link #DIRECT_TIMER_MAX_NANOS} get one; see {@link BatchExecutor#armDeadline}.
 */
final class DeadlineGuard implements AutoCloseable {
    /** Longest deadline that is timed exactly; a longer one may be noticed up to one sweep interval late. */
    static final long DIRECT_TIMER_MAX_NANOS = TimeUnit.SECONDS.toNanos(2);
    /** How often the engine looks for active tasks whose deadline has passed. */
    static final long SWEEP_INTERVAL_MILLIS = 250L;

    static final DeadlineGuard NOOP = new DeadlineGuard();

    private final @Nullable ScheduledExecutorService scheduler;
    private volatile @Nullable BatchDeadline deadline;
    private volatile @Nullable ActiveTaskHandle<?> @Nullable [] handles;
    private final AtomicBoolean done = new AtomicBoolean();
    private final AtomicReference<@Nullable ScheduledFuture<?>> pending = new AtomicReference<>();

    private DeadlineGuard() {
        this.scheduler = null;
        this.deadline = null;
        this.handles = null;
        this.done.set(true);
    }

    DeadlineGuard(
        ScheduledExecutorService scheduler,
        BatchDeadline deadline,
        @Nullable ActiveTaskHandle<?>[] handles
    ) {
        this.scheduler = scheduler;
        this.deadline = deadline;
        this.handles = handles;
        scheduleNext(deadline.remainingNanos());
    }

    private void scheduleNext(long delayNanos) {
        if (done.get() || scheduler == null) {
            return;
        }
        try {
            ScheduledFuture<?> future = scheduler.schedule(this::onTick, Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
            pending.set(future);
            if (done.get()) {
                future.cancel(false);
            }
        } catch (RuntimeException ignored) {
            // Scheduler shut down during close()
        }
    }

    private void onTick() {
        BatchDeadline d = deadline;
        @Nullable ActiveTaskHandle<?>[] h = handles;
        if (done.get() || d == null || h == null) {
            return;
        }
        if (d.pass()) {
            for (ActiveTaskHandle<?> handle : h) {
                if (handle != null) {
                    handle.interruptForDeadline();
                }
            }
        } else {
            scheduleNext(d.remainingNanos());
        }
    }

    @Override
    public void close() {
        done.set(true);
        deadline = null;
        handles = null;
        ScheduledFuture<?> future = pending.getAndSet(null);
        if (future != null) {
            future.cancel(false);
        }
    }
}
