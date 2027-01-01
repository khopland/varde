package io.github.khopland.varde;

/** How a task in the history ended. One that Varde gave up on is a {@link DeadLetterTask} instead. */
public enum TaskOutcome {
    SUCCEEDED,
    CANCELLED,
    EXPIRED,
    DISCARDED,
    /** {@link Decision#filtered}: finished without doing its work; the reason is in {@code lastError}. */
    FILTERED
}
