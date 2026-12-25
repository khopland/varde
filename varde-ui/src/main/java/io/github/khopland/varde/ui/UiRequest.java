package io.github.khopland.varde.ui;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A transport-agnostic HTTP request to {@link VardeUi}.
 *
 * <p>Adapters (Spring MVC, Jakarta Servlet, Ktor, Javalin, {@link VardeUiServer}, and so on) authenticate the caller
 * using whatever auth stack the application already runs, translate that identity into a {@link UiUser} (or {@code null}
 * if unauthenticated), and pass it here.
 *
 * @param method HTTP method, e.g. {@code GET} or {@code POST}
 * @param path request path relative to {@link VardeUi}'s base path (or including the base path), e.g. {@code /} or
 *     {@code /api/topics}
 * @param query raw query string without a leading {@code ?}, or {@code null}
 * @param body UTF-8 request body for {@code POST} requests, or {@code null}
 * @param user who sent the request, or {@code null} if unauthenticated (which refuses {@code /api/*} requests with 403)
 * @param csrfPresent whether the request carried a non-blank {@value VardeUi#CSRF_HEADER} header
 */
public record UiRequest(
    String method,
    String path,
    @Nullable String query,
    @Nullable String body,
    @Nullable UiUser user,
    boolean csrfPresent
) {

    public UiRequest {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(path, "path");
    }
}
