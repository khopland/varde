/**
 * {@link io.github.khopland.varde.ratelimit.RateLimit}: a token bucket in Postgres in front of the claim, which all nodes
 * share, and {@link io.github.khopland.varde.ratelimit.RateLimitAdmin} for live overrides. Register {@code RateLimit}
 * with {@code Varde.Builder.extension(...)}.
 */
@NullMarked
package io.github.khopland.varde.ratelimit;

import org.jspecify.annotations.NullMarked;
