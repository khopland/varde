/**
 * Durable workflows for Varde.
 *
 * <p>Implement {@link io.github.khopland.varde.flow.WorkflowHandler} and register it with
 * {@link io.github.khopland.varde.flow.VardeFlows#register(io.github.khopland.varde.flow.WorkflowHandler)} (Spring Boot
 * registers handler beans itself). Runs are durable: each one replays its journal on every activation,
 * through the deterministic {@link io.github.khopland.varde.flow.Flow} context.
 */
@NullMarked
package io.github.khopland.varde.flow;

import org.jspecify.annotations.NullMarked;
