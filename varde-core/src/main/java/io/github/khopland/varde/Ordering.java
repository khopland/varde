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
     *   <li><b>Dead letters</b> leave the line by default; set
     *       {@link TopicOptions.Builder#blockLaneOnDeadLetter(boolean)} to hold the identifier until the
     *       dead letter is revived or discarded.</li>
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
     * Newest-first concurrent execution with no per-identifier restriction.
     *
     * <p>Claims ready tasks ordered by {@code priority DESC, task_id DESC} so the most recently pushed
     * tasks at the highest priority run first.
     */
    LIFO((short) 2);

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
            case 2 -> LIFO;
            default -> throw new IllegalArgumentException("Unknown ordering code: " + code);
        };
    }
}
