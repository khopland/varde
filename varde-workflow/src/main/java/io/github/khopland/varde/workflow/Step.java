package io.github.khopland.varde.workflow;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Code that a run runs once, to record what it gives.
 *
 * @param path   its place in the run
 * @param type   what it gives, or null if that is nothing
 * @param source the name of its entry, see {@link Journal.Entry#source}
 */
record Step(String path, EventKind kind, @Nullable TypeRef<?> type, StepOptions options, String source, Code code) {

    @FunctionalInterface
    interface Code {
        /** {@code connection} is null unless the step {@linkplain #sql has SQL}. */
        @Nullable Object run(@Nullable Connection connection, Attempt attempt) throws Exception;
    }

    /** One time that a step runs. */
    static final class Attempt {
        /** Tasks to push together with the record of the step. */
        final List<TaskDraft<?>> pushes = new ArrayList<>();
        @Nullable Object result;
        @Nullable Throwable failure;
        int durationMs;
        boolean recorded;
    }

    /** Whether the code runs in the transaction that records it. */
    boolean sql() {
        return kind == EventKind.TRANSACT;
    }

    /** Whether the code may run again, so that what the run has done before it need not be saved first. */
    boolean isPure() {
        return kind != EventKind.STEP && kind != EventKind.TRANSACT;
    }

    static String checkedName(String name) {
        Checks.notBlank(name, "step name");
        Checks.that(name.chars().noneMatch(c -> c == '/' || c == '[' || c == ']' || c == '#' || c == Journal.VALUE),
            "Step name '" + name + "' must not contain '/', '[', ']', '#' or a line break");
        return name;
    }
}
