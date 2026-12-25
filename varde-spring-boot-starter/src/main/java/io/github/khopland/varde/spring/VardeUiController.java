package io.github.khopland.varde.spring;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import io.github.khopland.varde.ui.UiRequest;
import io.github.khopland.varde.ui.UiResponse;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUi;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;

/**
 * Spring MVC controller hosting {@link VardeUi} inside the application's own servlet container at
 * {@code varde.ui.path} (default {@code /varde}), so the application's own authentication and authorization
 * filters (Spring Security, OIDC, session cookies, JWT filters, and so on) protect it automatically.
 *
 * <p>Intentionally not annotated with {@code @Controller} so component scanning never registers it when
 * {@link VardeUiAutoConfiguration} is disabled; Spring MVC's {@code RequestMappingHandlerMapping} detects the
 * class-level {@code @RequestMapping} when it is registered as a bean.
 */
@RequestMapping({"${varde.ui.path:/varde}", "${varde.ui.path:/varde}/**"})
public class VardeUiController {

    private final VardeUi ui;
    private final VardeUiUserResolver userResolver;

    public VardeUiController(VardeUi ui, VardeUiUserResolver userResolver) {
        this.ui = Objects.requireNonNull(ui, "ui");
        this.userResolver = Objects.requireNonNull(userResolver, "userResolver");
    }

    @RequestMapping(method = {RequestMethod.GET, RequestMethod.POST})
    public ResponseEntity<byte[]> handle(HttpServletRequest request) throws IOException {
        String method = request.getMethod();
        String path = relativePath(request);
        boolean isApi = isApiPath(path);
        boolean post = "POST".equals(method);

        String csrf = request.getHeader(VardeUi.CSRF_HEADER);
        boolean csrfPresent = csrf != null && !csrf.isBlank();
        UiUser user = isApi ? userResolver.resolve(request) : null;

        String body = null;
        if (isApi && post && csrfPresent && user != null && user.mayChange()) {
            long contentLength = request.getContentLengthLong();
            if (contentLength > VardeUi.MAX_REQUEST_BODY_BYTES) {
                return bodyTooLarge();
            }
            byte[] bytes = request.getInputStream().readNBytes(VardeUi.MAX_REQUEST_BODY_BYTES + 1);
            if (bytes.length > VardeUi.MAX_REQUEST_BODY_BYTES) {
                return bodyTooLarge();
            }
            if (bytes.length > 0) {
                body = new String(bytes, StandardCharsets.UTF_8);
            }
        }

        UiResponse response = ui.handle(new UiRequest(
            method, path, request.getQueryString(), body, user, csrfPresent));
        return toResponseEntity(response);
    }

    private String relativePath(HttpServletRequest request) {
        String uri = Objects.requireNonNullElse(request.getRequestURI(), "/");
        String contextPath = Objects.requireNonNullElse(request.getContextPath(), "");
        if (!contextPath.isEmpty() && uri.startsWith(contextPath)) {
            uri = uri.substring(contextPath.length());
        }
        return uri.isEmpty() ? "/" : uri;
    }

    private boolean isApiPath(String path) {
        String base = ui.basePath();
        String rel = !base.isEmpty() && path.startsWith(base + "/") ? path.substring(base.length()) : path;
        return rel.startsWith("/api/");
    }

    private static ResponseEntity<byte[]> bodyTooLarge() {
        return toResponseEntity(new UiResponse(
            413,
            "application/json; charset=utf-8",
            "{\"error\":\"body_too_large\"}".getBytes(StandardCharsets.UTF_8),
            "no-store"
        ));
    }

    private static ResponseEntity<byte[]> toResponseEntity(UiResponse response) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.CONTENT_TYPE, response.contentType());
        VardeUi.SECURITY_HEADERS.forEach(headers::set);
        if (response.cacheControl() != null) {
            headers.set(HttpHeaders.CACHE_CONTROL, response.cacheControl());
        }
        return ResponseEntity.status(response.status()).headers(headers).body(response.body());
    }
}
