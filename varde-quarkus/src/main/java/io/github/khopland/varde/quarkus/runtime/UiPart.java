package io.github.khopland.varde.quarkus.runtime;

import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;

/** Lets the dashboard show an optional part of Varde. */
public interface UiPart {
    void addTo(VardeUi.Builder builder);

    void addTo(VardeUiServer.Builder builder);
}
