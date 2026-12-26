package io.github.khopland.varde.quarkus;

import io.github.khopland.varde.ui.VardeUiServer;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Changes how the dashboard's own server is built, such as who may use it ({@link VardeUiServer.Builder#users}). Declare a CDI bean
 * of this type. It has no part in a dashboard that Quarkus serves; see {@link VardeUiUserResolver} for that one.
 */
@Experimental
@FunctionalInterface
public interface VardeUiConfigurer {
    void configure(VardeUiServer.Builder builder);
}
