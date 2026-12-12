/**
 * Ready-made {@link io.github.khopland.varde.extension.TopicExtension}s for calling fragile or rate-limited
 * dependencies: {@link io.github.khopland.varde.resilience.RateLimit} (a token bucket in front of the claim, per node
 * or split across the live nodes) and {@link io.github.khopland.varde.resilience.CircuitBreaker} (stops claiming while
 * a dependency keeps failing). Register them with {@code Varde.Builder.extension(...)}.
 */
@NullMarked
package io.github.khopland.varde.resilience;

import org.jspecify.annotations.NullMarked;
