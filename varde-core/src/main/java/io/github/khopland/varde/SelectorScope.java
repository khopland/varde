package io.github.khopland.varde;

/** Which tasks a {@link TaskSelector} targets during dry-run {@link VardeAdmin#count} and {@link VardeAdmin#preview} calls. */
public enum SelectorScope {
    /** Ready, active, and scheduled tasks in {@code varde.run_queue}. */
    QUEUE,
    /** Dead letters in {@code varde.task_outcome}. */
    DEAD_LETTER,
    /** Replayable finished tasks in {@code varde.task_outcome}, which leaves out dead letters. */
    OUTCOME
}
