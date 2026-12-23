package io.github.khopland.varde.recurring;

import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.engine.EngineSupport;

/**
 * Lifecycle hook for observing recurring schedule fires without coupling {@code varde-recurring}
 * to any metrics or tracing library. What it throws is logged at debug level and otherwise ignored.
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

    /** Combines several observers into one, invoking them in registration order. One that throws does not stop the others. */
    static SchedulerObserver composite(List<SchedulerObserver> observers) {
        Objects.requireNonNull(observers, "observers");
        List<SchedulerObserver> copy = observers.stream().filter(o -> o != NOOP).toList();
        return copy.isEmpty() ? NOOP : new CompositeSchedulerObserver(copy);
    }
}

/** Passes everything on to several observers. One that throws fails neither the others nor what they observe. */
final class CompositeSchedulerObserver implements SchedulerObserver {

    private final List<SchedulerObserver> observers;

    CompositeSchedulerObserver(List<SchedulerObserver> observers) {
        this.observers = List.copyOf(observers);
    }

    @Override
    public void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {
        for (SchedulerObserver observer : observers) {
            EngineSupport.observe(() -> observer.onFired(scheduleName, topicName, manual, durationNanos));
        }
    }

    @Override
    public void onFireFailed(String scheduleName, String topicName, Throwable error, long durationNanos) {
        for (SchedulerObserver observer : observers) {
            EngineSupport.observe(() -> observer.onFireFailed(scheduleName, topicName, error, durationNanos));
        }
    }
}
