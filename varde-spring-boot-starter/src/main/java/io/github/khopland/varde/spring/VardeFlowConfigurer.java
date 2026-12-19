package io.github.khopland.varde.spring;

import io.github.khopland.varde.flow.VardeFlows;

/**
 * Callback bean for adjusting the {@link VardeFlows.Builder} before the auto-configured {@link VardeFlows} is built,
 * as {@link VardeConfigurer} does for {@code Varde.Builder}. Runs after the {@code varde.flow.*} properties are applied,
 * in {@link org.springframework.core.annotation.Order @Order}.
 */
@FunctionalInterface
public interface VardeFlowConfigurer {

    void configure(VardeFlows.Builder builder);
}
