/**
 * Checkpointed tasks and durable workflows for Varde.
 *
 * <p>{@link io.github.khopland.varde.flow.VardeFlows#checkpointed(io.github.khopland.varde.flow.CheckpointedHandler)}
 * turns a multi-step task handler into one that resumes after its last completed step when the task is retried,
 * revived from the dead letters or picked up by another node.
 */
@org.jspecify.annotations.NullMarked
package io.github.khopland.varde.flow;
