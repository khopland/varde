package io.github.khopland.varde.ui;

import java.io.IOException;

import com.sun.net.httpserver.HttpExchange;

/** Keeps {@link VardeUiServer} free of the optional {@code varde-workflow}, so that it also runs without that module. */
interface FlowsUiEndpoint {
    boolean handleGet(HttpExchange ex, String path) throws IOException;
    boolean handlePost(HttpExchange ex, String path) throws IOException;
}
