package io.github.khopland.varde;

/**
 * Outcome of pushing a single task.
 */
public record PushResult(long taskId, Status status) {

    public enum Status {
        ENQUEUED,
        COALESCED,
        DEDUPLICATED
    }
}
