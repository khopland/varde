package io.github.khopland.varde.quarkus.junit;

import io.github.khopland.varde.feed.VardeFeeds;

import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import org.jetbrains.annotations.ApiStatus.Internal;

/** Resets the feeds after the tasks are deleted, so that the polls it starts them with stay. */
@Internal
@Singleton
public final class FeedTestHook implements TestHook {
    private final Instance<VardeFeeds> feeds;

    FeedTestHook(Instance<VardeFeeds> feeds) {
        this.feeds = feeds;
    }

    @Override
    public void afterReset() {
        VardeFeeds found = feeds.get();
        if (found.isRunning()) {
            found.resetForTests();
        }
    }
}
