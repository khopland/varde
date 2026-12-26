package io.github.khopland.varde.quarkus.junit;

import java.util.List;

import org.jetbrains.annotations.ApiStatus.Internal;

/** Lets the clock and the reset reach a part of Varde that is optional. */
@Internal
public interface TestHook {
    /** After the clock has moved forward. */
    default void afterClockMove() {}

    /** While Varde is reset, before its tasks are deleted. */
    default void onReset() {}

    /** The tables whose rows are deleted then, children before parents. */
    default List<String> tablesToWipe() {
        return List.of();
    }

    /** After the tasks are deleted, while nothing runs yet. */
    default void afterReset() {}
}
