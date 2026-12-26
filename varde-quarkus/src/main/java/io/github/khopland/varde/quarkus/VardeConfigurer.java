package io.github.khopland.varde.quarkus;

import io.github.khopland.varde.Varde;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Changes how Varde is built, after the configuration properties are applied. Declare a CDI bean of this type. The one with the
 * highest {@code @Priority} runs first.
 */
@Experimental
@FunctionalInterface
public interface VardeConfigurer {
    void configure(Varde.Builder builder);
}
