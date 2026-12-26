package io.github.khopland.varde.quarkus.runtime;

import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;

import jakarta.inject.Singleton;

/** Shows feeds in the dashboard. */
@Singleton
public final class UiFeeds implements UiPart {
    private final VardeFeeds feeds;

    UiFeeds(VardeFeeds feeds) {
        this.feeds = feeds;
    }

    @Override
    public void addTo(VardeUi.Builder builder) {
        builder.feeds(feeds);
    }

    @Override
    public void addTo(VardeUiServer.Builder builder) {
        builder.feeds(feeds);
    }
}
