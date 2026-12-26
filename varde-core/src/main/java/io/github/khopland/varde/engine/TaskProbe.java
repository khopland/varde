package io.github.khopland.varde.engine;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** Follows the tasks of a node for the test kit, and makes them fail. Not for applications. */
public interface TaskProbe {

    /** What becomes of a commit. */
    enum Fate {
        KEPT,
        /** Rolled back. The task runs again as after the death of its node. */
        NODE_DIED,
        /** Rolled back. The task runs again as if this attempt never had, which no limit counts. */
        LOST
    }

    /** Before a handler gets the task. Returns how much later it is to get it, or null for now. */
    default @Nullable Duration postpone(Task<?> task) {
        return null;
    }

    /**
     * Code of {@code tasks} has got to a place where the node could die. It leaves the code by throwing. {@code place} is null
     * where the code only must not go on if it has died already.
     */
    void reached(List<Task<?>> tasks, @Nullable String place);

    /** Everything that commits with the task has been written. The same attempt may ask more than once. */
    Fate commit(Task<?> task, Decision decision);
}
