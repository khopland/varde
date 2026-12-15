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
     * Atomically supersede any existing waiting ({@code READY} or {@code SCHEDULED}) tasks for
     * the same {@code (topic, identifier)} by cancelling them in {@code task_outcome}, then
     * enqueue the new task. Active (currently running) tasks are left untouched.
     */
    REPLACE
}
