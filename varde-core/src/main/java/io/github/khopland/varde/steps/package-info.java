/**
 * Sub-steps over one claimed batch: a {@link io.github.khopland.varde.steps.Pipeline} of
 * per-task and per-batch steps that share typed {@link io.github.khopland.varde.steps.TaskKey}
 * and {@link io.github.khopland.varde.steps.BatchKey} values through restricted
 * {@link io.github.khopland.varde.steps.TaskSupplement} and
 * {@link io.github.khopland.varde.steps.BatchSupplement} views, validated at {@code build()} time
 * and compiled into a plain {@link io.github.khopland.varde.BatchHandler}.
 *
 * <p>Everything here lives in memory for one batch: nothing is checkpointed, so a retried task
 * runs every step again.
 */
@NullMarked
package io.github.khopland.varde.steps;

import org.jspecify.annotations.NullMarked;
