package io.github.khopland.varde.workflow;

import java.time.Instant;
import org.jetbrains.annotations.ApiStatus.Experimental;

/** No signal came in the time that {@link Flow#await(String, Class, java.time.Duration)} was to wait. */
@Experimental
public final class AwaitTimeoutException extends StepFailedException {

    private final Instant deadline;

    AwaitTimeoutException(String step, String signal, Instant deadline) {
        super(step, step, new WorkflowError(AwaitTimeoutException.class.getName(),
            "No signal '" + signal + "' came before " + deadline, null));
        this.deadline = deadline;
    }

    public Instant deadline() {
        return deadline;
    }
}
