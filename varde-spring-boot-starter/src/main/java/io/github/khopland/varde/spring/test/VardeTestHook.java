package io.github.khopland.varde.spring.test;

/** Extension point letting add-ons (such as recurring schedules) follow test clock moves and resets. */
interface VardeTestHook {

    /** Called after the simulated clock moved forward. */
    void afterClockMove();

    /** Called during {@code VardeTester.reset()}, after the clock is back at real time. */
    void onReset();
}
