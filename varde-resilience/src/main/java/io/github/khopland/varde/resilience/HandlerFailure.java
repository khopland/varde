package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicOptions;

import org.jspecify.annotations.Nullable;

/** What a handler's failure says about the system that it calls. */
final class HandlerFailure {

    private HandlerFailure() {}

    /**
     * The failure as the engine sees it, on the handler's thread: a {@link TaskTimeoutException} if it was interrupted because
     * it ran for too long, or null if it was asked to stop, which says nothing.
     */
    static @Nullable Throwable cause(Throwable failure, List<? extends Task<?>> batch, TopicOptions options) {
        if (failure instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
            Task<?> task = batch.getFirst();
            if (batch.size() == 1 && task.isCancelRequested()) {
                return null;
            }
            if (!Instant.now().isBefore(task.deadline())) { // the engine makes the same of it once this has returned
                Duration timeout = options.executionTimeout();
                boolean hard = timeout != null && timeout.compareTo(options.batchDeadline()) <= 0;
                Duration limit = hard ? Objects.requireNonNull(timeout) : options.batchDeadline();
                return new TaskTimeoutException("The handler ran for longer than " + limit, limit, hard, failure);
            }
        }
        return failure;
    }
}
