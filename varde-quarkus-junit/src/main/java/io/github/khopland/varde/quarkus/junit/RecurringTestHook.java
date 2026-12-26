package io.github.khopland.varde.quarkus.junit;

import io.github.khopland.varde.recurring.VardeScheduler;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import org.jetbrains.annotations.ApiStatus.Internal;

/** Fires the schedules that are due when the clock moves. */
@Internal
@Singleton
public final class RecurringTestHook implements TestHook {
    private final Instance<VardeScheduler> scheduler;

    RecurringTestHook(Instance<VardeScheduler> scheduler) {
        this.scheduler = scheduler;
    }

    @Override
    public void afterClockMove() {
        VardeScheduler found = scheduler.get();
        if (found.isRunning()) {
            while (found.fireDueOnce() >= 50) {
                // until every schedule that is due has pushed its task
            }
            found.wake();
        }
    }

    @Override
    public void onReset() {
        VardeScheduler found = scheduler.get();
        if (found.isRunning()) {
            found.resetScheduleState();
        }
    }
}
