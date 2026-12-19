package io.github.khopland.varde.ui;

import java.io.IOException;

import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.Nullable;

/**
 * Decouples {@link VardeUiServer} from the optional {@code varde-feed} dependency so {@code varde-ui}
 * can run without {@code varde-feed} on the classpath.
 */
interface FeedsUiEndpoint {
    boolean handleGet(HttpExchange ex, String path) throws IOException;
    boolean handlePost(HttpExchange ex, String path) throws IOException;

    /** Whether {@code feed} is registered with this node's {@code VardeFeeds}. */
    boolean manages(String feed);

    /** Pauses or resumes a feed this node {@link #manages}, or one partition of it, through {@code VardeFeeds}. */
    void setPaused(String feed, @Nullable String partition, boolean paused, @Nullable String reason, String pausedBy);
}
