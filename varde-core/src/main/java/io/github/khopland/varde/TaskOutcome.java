package io.github.khopland.varde;

public enum TaskOutcome {
    SUCCEEDED,
    CANCELLED,
    EXPIRED,
    DISCARDED,
    /** {@link Decision#filtered}: finished without doing its work; the reason is in {@code lastError}. */
    FILTERED
}
