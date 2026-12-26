package io.github.khopland.varde.quarkus.runtime;

import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;

import jakarta.inject.Singleton;

/** Shows workflows in the dashboard. */
@Singleton
public final class UiWorkflows implements UiPart {
    private final VardeWorkflows workflows;

    UiWorkflows(VardeWorkflows workflows) {
        this.workflows = workflows;
    }

    @Override
    public void addTo(VardeUi.Builder builder) {
        builder.workflows(workflows);
    }

    @Override
    public void addTo(VardeUiServer.Builder builder) {
        builder.workflows(workflows);
    }
}
