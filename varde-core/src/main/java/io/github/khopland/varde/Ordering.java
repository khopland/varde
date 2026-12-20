package io.github.khopland.varde;

/**
 * Execution ordering guarantee for tasks within a topic.
 */
public enum Ordering {
    /** Tasks run concurrently with no per-identifier restriction. */
    FIFO((short) 0),
    /**
     * At most one task per identifier runs at a time, in order.
     *
     * <ul>
     *   <li><b>Order</b> is priority first, then push order ({@code task_id}). A higher-priority task
     *       runs before lower-priority tasks for the same identifier.</li>
     *   <li><b>A claimed task keeps its place.</b> While it waits to run again (retry backoff or
     *       {@link Decision#later}), tasks behind it in {@code (priority, task_id)} order for its
     *       identifier wait too; higher-priority tasks (or earlier tasks of the same priority) are
     *       not held back.</li>
     *   <li><b>Dead letters and suspended tasks</b> leave the line by default ({@link LaneBlocking#NONE})
     *       so subsequent tasks for the same identifier can run. Configure
     *       {@link TopicOptions.Builder#laneBlocking(LaneBlocking)} to hold the identifier's lane on
     *       dead letters (and optionally suspended tasks) until resolved or cleared by
     *       {@link Insertion#REPLACE}.</li>
     *   <li><b>Delayed tasks</b> that have never run do not block: a task pushed with a delay waits for
     *       its {@code runAt}, and other tasks for its identifier may run before it.</li>
     *   <li><b>Concurrent pushes.</b> Push takes no locks, so push order is {@code task_id} order, which
     *       is not always commit order: if two open transactions push for the same identifier, the one
     *       that pushed second can commit first and run first. Serialize them on a domain row (as most
     *       {@code @Transactional} code already does) when that matters.</li>
     * </ul>
     *
     * <p>Claims are spread over 64 shards of the identifier hash, so different identifiers are claimed in
     * parallel across workers and nodes.
     */
    SINGULAR((short) 1),
    /**
     * Tasks are shared fairly between fairness keys, so a key with a large backlog cannot starve the others.
     *
     * <ul>
     *   <li><b>Fairness key.</b> A task's key is its identifier, or the key set with
     *       {@link TaskDraft.Builder#fairnessKey(String)}, such as a tenant id.</li>
     *   <li><b>Turns.</b> Each claim gives the keys with the fewest running tasks a turn first: a key with one task
     *       waiting runs as soon as a worker is free, however many tasks another key has queued.</li>
     *   <li><b>Limit.</b> With {@link TopicOptions.Builder#maxConcurrencyPerKey(Integer)}, no more than that many tasks
     *       of a key run at once across all nodes. Without it, a key may use every free worker when the others have
     *       nothing waiting.</li>
     *   <li><b>Order within a key</b> is priority first, then push order, but tasks of a key may run in parallel
     *       and finish in any order: for one task per key at a time, use {@link #SINGULAR} (or a limit of 1).</li>
     * </ul>
     *
     * <p>Keys hash to the same 64 shards as {@link #SINGULAR} identifiers, and nodes lease shards the same way.
     */
    FAIR((short) 2);

    private final short code;

    Ordering(short code) {
        this.code = code;
    }

    public short code() {
        return code;
    }

    public static Ordering fromCode(short code) {
        return switch (code) {
            case 0 -> FIFO;
            case 1 -> SINGULAR;
            case 2 -> FAIR;
            default -> throw new IllegalArgumentException("Unknown ordering code: " + code);
        };
    }
}
