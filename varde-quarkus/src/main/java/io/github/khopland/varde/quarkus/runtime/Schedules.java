package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import jakarta.inject.Singleton;

/** The schedules of {@code @VardeScheduled} methods, once they are registered. */
@Singleton
public final class Schedules {
    private volatile List<TaskMethods.Schedule> found = List.of();

    void set(List<TaskMethods.Schedule> schedules) {
        found = schedules;
    }

    List<TaskMethods.Schedule> found() {
        return found;
    }
}
