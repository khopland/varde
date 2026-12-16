package io.github.khopland.varde.ui;

import java.io.IOException;

import com.sun.net.httpserver.HttpExchange;

/**
 * Decouples {@link VardeUiServer} from the optional {@code varde-flow} dependency so {@code varde-ui}
 * can run without {@code varde-flow} on the classpath.
 */
interface FlowsUiEndpoint {
    boolean handleGet(HttpExchange ex, String path) throws IOException;
    boolean handlePost(HttpExchange ex, String path) throws IOException;
}
