package io.github.khopland.varde;

/**
 * Head-of-line blocking policy for {@link Ordering#SINGULAR} topics when a task for an identifier
 * is a dead letter or {@link VardeAdmin.QueueState#SUSPENDED}.
 *
 * <p>A {@code SINGULAR} topic always serializes active and retrying tasks per identifier; this policy
 * controls whether a dead-lettered or suspended task continues to hold its identifier's lane so later
 * tasks for the same identifier wait until the blocking task is revived, discarded, resumed, cancelled,
 * or cleared by {@link Insertion#REPLACE}.
 */
public enum LaneBlocking {
    /**
     * Dead-lettered and suspended tasks leave the line; later tasks for the same identifier can run
     * (default).
     */
    NONE,

    /**
     * Any dead-lettered task for an identifier blocks all queued tasks for that identifier until the
     * dead letter is revived, discarded, or cleared by {@link Insertion#REPLACE}. Suspended tasks do
     * not block.
     */
    ON_DEAD_LETTER,

    /**
     * Any dead-lettered or {@link VardeAdmin.QueueState#SUSPENDED} task for an identifier blocks all
     * queued tasks for that identifier until every blocking task is resolved (revived, discarded,
     * resumed, cancelled, or cleared by {@link Insertion#REPLACE}).
     */
    ON_DEAD_LETTER_AND_SUSPENDED
}
