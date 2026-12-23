package io.github.khopland.varde.ui;

import org.jspecify.annotations.Nullable;

/**
 * Part of the dashboard's API. Workflows and feeds have their own, so that {@link VardeUiServer} runs without those modules
 * on the classpath.
 */
interface UiEndpoint {

    /** Null if there is nothing at that path here. */
    @Nullable UiAnswer get(UiCall call);

    /** Null if there is no such action here. Only called for a user who may change things. */
    @Nullable UiAnswer post(UiCall call);
}
