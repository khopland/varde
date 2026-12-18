package io.github.khopland.varde.spring.test;

import java.util.List;

/** Extension point letting add-ons (recurring schedules, flows, feeds, crypto) follow test clock moves and resets. */
interface VardeTestHook {

    /** Called after the simulated clock moved forward. */
    default void afterClockMove() {}

    /** Called during {@code VardeTester.reset()}, after the clock is back at real time and before tasks are wiped. */
    default void onReset() {}

    /**
     * Tables in the engine's schema whose rows {@code VardeTester.reset()} deletes, children before parents, right
     * after {@link #onReset()}. Asked at every reset, so a hook can leave out tables of a bean that is absent.
     */
    default List<String> tablesToWipe() {
        return List.of();
    }

    /** Called during {@code VardeTester.reset()} after tasks are wiped, while workers still claim nothing. */
    default void afterReset() {}
}
