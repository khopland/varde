/**
 * Ready-made {@link io.github.khopland.varde.extension.TopicExtension}s for calling fragile or rate-limited
 * dependencies and sharing worker capacity across topics:
 * {@link io.github.khopland.varde.resilience.RateLimit} (a token bucket in front of the claim, per node or shared
 * cluster-wide in Postgres), {@link io.github.khopland.varde.resilience.CircuitBreaker} (stops claiming while a
 * dependency keeps failing), {@link io.github.khopland.varde.resilience.DeadLetterGuard} (pauses a topic whose tasks become
 * dead letters in numbers), and {@link io.github.khopland.varde.resilience.PrioritizingTaskLimiter} (a node-wide
 * shared worker permit pool that favors higher-priority topics over batch/backfill topics). Register them with
 * {@code Varde.Builder.extension(...)}.
 */
@NullMarked
package io.github.khopland.varde.resilience;

import org.jspecify.annotations.NullMarked;
