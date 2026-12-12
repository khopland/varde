package io.github.khopland.varde.engine;

import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;

/** Interrupts a batch's handles when its deadline passes. */
final class DeadlineGuard implements AutoCloseable {
    static final DeadlineGuard NOOP = new DeadlineGuard();

    private final @Nullable ScheduledExecutorService scheduler;
    private final @Nullable BatchDeadline deadline;
    private final List<? extends ActiveTaskHandle<?>> handles;
    private final AtomicBoolean done = new AtomicBoolean();
    private final AtomicReference<@Nullable ScheduledFuture<?>> pending = new AtomicReference<>();

    private DeadlineGuard() {
        this.scheduler = null;
        this.deadline = null;
        this.handles = List.of();
        this.done.set(true);
    }

    DeadlineGuard(ScheduledExecutorService scheduler, BatchDeadline deadline, List<? extends ActiveTaskHandle<?>> handles) {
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
        if (done.get() || deadline == null) {
            return;
        }
        if (deadline.pass()) {
            for (ActiveTaskHandle<?> handle : handles) {
                handle.interruptForDeadline();
            }
        } else {
            scheduleNext(deadline.remainingNanos());
        }
    }

    @Override
    public void close() {
        done.set(true);
        ScheduledFuture<?> future = pending.getAndSet(null);
        if (future != null) {
            future.cancel(false);
        }
    }
}
