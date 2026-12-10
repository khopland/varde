package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;

/**
 * Callback bean for registering topics, handlers, and customizers on Varde's builder.
 */
@FunctionalInterface
public interface VardeConfigurer {

    void configure(Varde.Builder builder);
}
