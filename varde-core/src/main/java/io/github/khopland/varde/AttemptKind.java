package io.github.khopland.varde;

/** How a failed attempt was decided. */
public enum AttemptKind {
    /** A retry that counted against the retry budget (it may have exhausted it and dead-lettered the task). */
    RETRY,
    /** A retry that did not count against the budget. */
    UNCOUNTED_RETRY,
    /** The handler asked for a dead letter directly. */
    DEAD_LETTER
}
