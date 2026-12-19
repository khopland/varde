package io.github.khopland.varde;

/**
 * Head-of-line blocking policy for {@link Ordering#SINGULAR} topics when a task for an identifier
 * is parked in {@code dead_letter} or {@link VardeAdmin.QueueState#SUSPENDED}.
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
    NONE((short) 0),

    /**
     * Any dead-lettered task for an identifier blocks all queued tasks for that identifier until the
     * dead letter is revived, discarded, or cleared by {@link Insertion#REPLACE}. Suspended tasks do
     * not block.
     */
    ON_DEAD_LETTER((short) 1),

    /**
     * Any dead-lettered or {@link VardeAdmin.QueueState#SUSPENDED} task for an identifier blocks all
     * queued tasks for that identifier until every blocking task is resolved (revived, discarded,
     * resumed, cancelled, or cleared by {@link Insertion#REPLACE}).
     */
    ON_DEAD_LETTER_AND_SUSPENDED((short) 2);

    private final short code;

    LaneBlocking(short code) {
        this.code = code;
    }

    public short code() {
        return code;
    }

    public static LaneBlocking fromCode(short code) {
        return switch (code) {
            case 0 -> NONE;
            case 1 -> ON_DEAD_LETTER;
            case 2 -> ON_DEAD_LETTER_AND_SUSPENDED;
            default -> throw new IllegalArgumentException("Unknown laneBlocking code: " + code);
        };
    }
}
