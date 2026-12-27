/**
 * {@link io.github.khopland.varde.resilience.RateLimit}: a token bucket in Postgres in front of the claim, which all nodes
 * share. Register it with {@code Varde.Builder.extension(...)}.
 */
@NullMarked
package io.github.khopland.varde.resilience;

import org.jspecify.annotations.NullMarked;
