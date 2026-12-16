/**
 * Checkpointed tasks and durable workflows for Varde.
 *
 * <p>{@link io.github.khopland.varde.flow.VardeFlows#checkpointed(io.github.khopland.varde.flow.CheckpointedHandler)}
 * turns a multi-step task handler into one that resumes after its last completed step when the task is retried,
 * revived from the dead letters or picked up by another node.
 *
 * <p>{@link io.github.khopland.varde.flow.WorkflowHandler}s bound via
 * {@link io.github.khopland.varde.flow.Workflow#handle(io.github.khopland.varde.flow.WorkflowHandler)} or registered with
 * {@link io.github.khopland.varde.flow.VardeFlows.Builder#workflow(io.github.khopland.varde.flow.WorkflowRef, io.github.khopland.varde.flow.WorkflowHandler)} are durable: each run
 * replays its journal on every activation, through the deterministic {@link io.github.khopland.varde.flow.Flow}
 * context.
 */
@org.jspecify.annotations.NullMarked
package io.github.khopland.varde.flow;
