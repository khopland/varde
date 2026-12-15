package io.github.khopland.varde.spring;

import java.util.function.Consumer;

import io.github.khopland.varde.recurring.RecurringSchedule;

/**
 * Callback bean for registering recurring schedules without declaring one {@code RecurringSchedule}
 * bean per schedule.
 *
 * <p>Collected by {@code VardeRecurringAutoConfiguration} and registered on the {@code VardeScheduler}
 * alongside any {@link RecurringSchedule} beans.
 */
@FunctionalInterface
public interface RecurringConfigurer {

    /** Adds schedules through {@code register}. */
    void configure(Consumer<RecurringSchedule<?>> register);
}
