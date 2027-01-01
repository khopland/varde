package io.github.khopland.varde;

/**
 * One {@code run_queue} index. {@code estimatedBloat} is the estimated dead-space fraction (0..1);
 * {@code valid} is false while a concurrent build or rebuild is incomplete or after one failed.
 */
public record IndexStats(String name, long sizeBytes, double estimatedBloat, boolean valid) {}
