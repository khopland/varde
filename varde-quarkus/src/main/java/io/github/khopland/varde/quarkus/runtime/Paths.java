package io.github.khopland.varde.quarkus.runtime;

import io.vertx.ext.web.RoutingContext;
import org.eclipse.microprofile.config.ConfigProvider;

/** Paths as the application writes them. */
public final class Paths {
    private Paths() {}

    /** The path of a request below {@code quarkus.http.root-path}, wherever in the application its router is mounted. */
    public static String below(RoutingContext request) {
        String path = request.normalizedPath();
        String root = ConfigProvider.getConfig().getOptionalValue("quarkus.http.root-path", String.class).orElse("/");
        String prefix = (root.startsWith("/") ? root : "/" + root).replaceAll("/+$", "");
        String below = path.startsWith(prefix) ? path.substring(prefix.length()) : path;
        return below.startsWith("/") ? below : "/" + below;
    }
}
