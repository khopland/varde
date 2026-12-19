package io.github.khopland.varde.spring;

import io.github.khopland.varde.workflow.VardeWorkflows;

/**
 * Callback bean for adjusting the {@link VardeWorkflows.Builder} before the auto-configured {@link VardeWorkflows} is built,
 * as {@link VardeConfigurer} does for {@code Varde.Builder}. Runs after the {@code varde.workflow.*} properties are applied,
 * in {@link org.springframework.core.annotation.Order @Order}.
 */
@FunctionalInterface
public interface VardeWorkflowConfigurer {

    void configure(VardeWorkflows.Builder builder);
}
