/**
 * Sub-steps over one claimed batch: a {@link io.github.khopland.varde.steps.Pipeline} of
 * per-task and per-batch steps that share a {@link io.github.khopland.varde.steps.Supplement},
 * built into a plain {@link io.github.khopland.varde.BatchHandler}.
 *
 * <p>Everything here lives in memory for one batch: nothing is checkpointed, so a retried task
 * runs every step again.
 */
@NullMarked
package io.github.khopland.varde.steps;

import org.jspecify.annotations.NullMarked;
