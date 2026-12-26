package io.github.khopland.varde.quarkus;

import io.github.khopland.varde.workflow.VardeWorkflows;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Changes how {@link VardeWorkflows} is built, after the configuration properties are applied. Declare a CDI bean of this type.
 * The one with the highest {@code @Priority} runs first.
 */
@Experimental
@FunctionalInterface
public interface VardeWorkflowConfigurer {
    void configure(VardeWorkflows.Builder builder);
}
