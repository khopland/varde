package io.github.khopland.varde.workflow;

import io.github.khopland.varde.RetryPolicy;
import java.time.Duration;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * How a step of a {@link Flow} is tried. Each method returns a changed copy:
 * {@code StepOptions.defaults().timeout(Duration.ofSeconds(10))}.
 *
 * @param retry   how often, or null for {@link WorkflowOptions#retryPolicy}
 * @param timeout when the step is interrupted, or null for never
 */
@Experimental
public record StepOptions(@Nullable RetryPolicy retry, @Nullable Duration timeout) {

    private static final StepOptions DEFAULTS = new StepOptions(null, null);

    public StepOptions {
        Checks.that(retry == null || retry.budget() == null, "Step retry policies cannot have a time budget (giveUpAfter)");
        if (timeout != null) {
            Checks.positive(timeout, "timeout");
        }
    }

    public static StepOptions defaults() {
        return DEFAULTS;
    }

    public StepOptions retry(RetryPolicy policy) {
        return new StepOptions(policy, timeout);
    }

    public StepOptions timeout(Duration limit) {
        return new StepOptions(retry, limit);
    }
}
