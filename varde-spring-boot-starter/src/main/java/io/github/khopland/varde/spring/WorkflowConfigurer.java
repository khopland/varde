package io.github.khopland.varde.spring;

import java.util.function.Consumer;

import io.github.khopland.varde.flow.VardeFlows;

/**
 * Callback bean for contributing workflows to {@link VardeFlows}, mirroring {@link VardeConfigurer}.
 *
 * <p>It is a {@link Consumer} of {@code VardeFlows.Builder}, which {@code VardeFlowAutoConfiguration} already
 * collects, so no extra auto-configuration is needed.
 */
@FunctionalInterface
public interface WorkflowConfigurer extends Consumer<VardeFlows.Builder> {
}
