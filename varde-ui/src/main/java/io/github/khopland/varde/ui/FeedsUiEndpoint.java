package io.github.khopland.varde.ui;

import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;

/** Operates feeds, without {@link VardeUiServer} needing {@code varde-feed} on the classpath. Returns false for paths it doesn't know. */
interface FeedsUiEndpoint {
    boolean handleGet(HttpExchange ex, FeedPath path) throws IOException;

    boolean handlePost(HttpExchange ex, FeedPath path) throws IOException;
}
