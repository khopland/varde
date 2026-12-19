package io.github.khopland.varde.recurring;

import java.util.List;
import java.util.Objects;

/**
 * Lifecycle hook for observing recurring schedule fires without coupling {@code varde-recurring}
 * to any metrics or tracing library.
 */
public interface SchedulerObserver {

    /** No-op observer used when none is configured. */
    SchedulerObserver NOOP = new SchedulerObserver() {};

    /**
     * Called when a schedule successfully pushes its task.
     *
     * @param scheduleName  name of the schedule
     * @param topicName     target topic name
     * @param manual        {@code true} when triggered via {@link VardeScheduler#triggerNow(String)}
     * @param durationNanos wall-clock duration of the fire operation in nanoseconds
     */
    default void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {}

    /**
     * Called when firing a schedule fails and backs off (or throws on a manual trigger).
     *
     * @param scheduleName  name of the schedule
     * @param topicName     target topic name (may be empty if unavailable)
     * @param error         failure that prevented firing
     * @param durationNanos wall-clock duration before failing in nanoseconds
     */
    default void onFireFailed(String scheduleName, String topicName, Throwable error, long durationNanos) {}

    /** Combines several observers into one, invoking them in registration order. */
    static SchedulerObserver composite(List<SchedulerObserver> observers) {
        Objects.requireNonNull(observers, "observers");
        List<SchedulerObserver> copy = observers.stream().filter(o -> o != NOOP).toList();
        if (copy.isEmpty()) {
            return NOOP;
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        return new CompositeSchedulerObserver(copy);
    }
}

final class CompositeSchedulerObserver implements SchedulerObserver {

    private final List<SchedulerObserver> observers;

    CompositeSchedulerObserver(List<SchedulerObserver> observers) {
        this.observers = List.copyOf(observers);
    }

    @Override
    public void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {
        for (SchedulerObserver observer : observers) {
            observer.onFired(scheduleName, topicName, manual, durationNanos);
        }
    }

    @Override
    public void onFireFailed(String scheduleName, String topicName, Throwable error, long durationNanos) {
        for (SchedulerObserver observer : observers) {
            observer.onFireFailed(scheduleName, topicName, error, durationNanos);
        }
    }
}
