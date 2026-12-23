package io.github.khopland.varde.workflow;

import java.time.Duration;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** How long a run keeps its business key, so that starting the workflow with that key returns this run. */
@Experimental
public record KeyUniqueness(@Nullable Duration window) {

    public static final KeyUniqueness FOREVER = new KeyUniqueness(null);
    public static final KeyUniqueness WHILE_OPEN = new KeyUniqueness(Duration.ZERO);

    /** While the run is open, and for this long after it has finished. */
    public static KeyUniqueness forDuration(Duration window) {
        return new KeyUniqueness(Checks.positive(window, "window"));
    }

    @Nullable Long windowMillis() {
        return window == null ? null : window.toMillis();
    }
}
