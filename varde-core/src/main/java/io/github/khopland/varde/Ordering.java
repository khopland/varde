package io.github.khopland.varde;

/**
 * Execution ordering guarantee for tasks within a topic.
 */
public enum Ordering {
    /** Tasks run concurrently with no per-identifier restriction. */
    FIFO((short) 0),
    /** At most one task per identifier executes at a time (64-way sharded claim locks, lock-free push). */
    SINGULAR((short) 1);

    private final short code;

    Ordering(short code) {
        this.code = code;
    }

    public short code() {
        return code;
    }
}
