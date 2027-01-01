package io.github.khopland.varde;

/**
 * Result of {@link VardeAdmin#replay(TaskSelector)}: how many tasks were replayed, and the highest original task id replayed
 * (the cursor for the next page, or {@link TaskSelector#afterTaskId()} when nothing matched).
 */
public record ReplayResult(int replayed, long lastTaskId) {}
