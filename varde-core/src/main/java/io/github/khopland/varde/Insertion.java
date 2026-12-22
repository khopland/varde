package io.github.khopland.varde;

/**
 * How a pushed task interacts with existing waiting tasks for the same identifier.
 */
public enum Insertion {
    /** Always enqueue a new task (100% lock-free). */
    APPEND,
    /**
     * Merge into an existing never-claimed coalescable task for the same identifier if present;
     * otherwise enqueue a new task. Never mutates an already-claimed or retrying task.
     */
    COALESCE,
    /**
     * Atomically cancel every existing non-active task for the same {@code (topic, identifier)} —
     * {@code READY}, {@code SCHEDULED}, {@code SUSPENDED}, and {@code dead_letter}, recorded as cancelled
     * in {@code task_outcome} — then enqueue the new task. Active (currently running) tasks are left
     * untouched.
     *
     * <p>Use this when pushing fresh authoritative state for a key that should also clear any
     * head-of-line-blocking dead-lettered or suspended tasks (see {@link LaneBlocking}).
     */
    REPLACE,
    /**
     * Like {@link #REPLACE}, but cancels only {@code READY} and {@code SCHEDULED} tasks:
     * {@code SUSPENDED} tasks and dead letters stay, and still block their key if {@link LaneBlocking}
     * says so.
     */
    REPLACE_WAITING
}
