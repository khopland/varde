package io.github.khopland.varde.spring.test;

/** Extension point letting add-ons (recurring schedules, feeds) follow test clock moves and resets. */
interface VardeTestHook {

    /** Called after the simulated clock moved forward. */
    default void afterClockMove() {}

    /** Called during {@code VardeTester.reset()}, after the clock is back at real time and before tasks are wiped. */
    default void onReset() {}

    /** Called during {@code VardeTester.reset()} after tasks are wiped, while workers still claim nothing. */
    default void afterReset() {}
}
