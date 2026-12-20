package io.github.khopland.varde.spring;

import io.github.khopland.varde.ui.VardeUiServer;

/**
 * Callback bean for customizing the auto-configured {@link VardeUiServer.Builder}
 * (for example, to configure a custom {@link VardeUiServer.Builder#authorizer}).
 */
@FunctionalInterface
public interface VardeUiConfigurer {

    void configure(VardeUiServer.Builder builder);
}
