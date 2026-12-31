package io.github.khopland.varde.spring;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Objects;

import io.github.khopland.varde.ui.UiRequest;
import io.github.khopland.varde.ui.UiResponse;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUi;

import jakarta.servlet.http.HttpServletRequest;
import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.annotation.Reflective;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

/**
 * Spring MVC controller hosting {@link VardeUi} inside the application's own servlet container at
 * {@code varde.ui.path} (default {@code /varde}), so the application's own authentication and authorization
 * filters (Spring Security, OIDC, session cookies, JWT filters, and so on) protect it automatically.
 *
 * <p>Intentionally not annotated with {@code @Controller} so component scanning never registers it when
 * {@link VardeUiAutoConfiguration} is disabled. Spring MVC doesn't find it by itself then, so the auto-configuration
 * registers it with {@link #registerWith}.
 */
public class VardeUiController {

    private static final String CSRF_TOKEN_CLASS = "org.springframework.security.web.csrf.CsrfToken";

    private final VardeUi ui;
    private final VardeUiUserResolver userResolver;

    public VardeUiController(VardeUi ui, VardeUiUserResolver userResolver) {
        this.ui = Objects.requireNonNull(ui, "ui");
        this.userResolver = Objects.requireNonNull(userResolver, "userResolver");
    }

    /** Sends the requests at the dashboard's path here. */
    void registerWith(RequestMappingHandlerMapping mapping) {
        RequestMappingInfo requests = RequestMappingInfo.paths(ui.basePath(), ui.basePath() + "/**")
            .methods(RequestMethod.GET, RequestMethod.POST).options(mapping.getBuilderConfiguration()).build();
        try {
            mapping.registerMapping(requests, this, VardeUiController.class.getMethod("handle", HttpServletRequest.class));
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(e);
        }
    }

    @Reflective // Spring MVC calls it, also in a native image
    public ResponseEntity<byte[]> handle(HttpServletRequest request) throws IOException {
        String method = request.getMethod();
        String path = relativePath(request);
        boolean isApi = isApiPath(path);
        boolean post = "POST".equals(method);

        if (post && !isAllowedOrigin(request)) {
            return forbiddenOrigin();
        }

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
        if (!isApi && response.status() == 200 && response.contentType().startsWith("text/html")) {
            response = adaptHtml(response, request);
        }
        return toResponseEntity(response);
    }

    private UiResponse adaptHtml(UiResponse response, HttpServletRequest request) {
        String contextPath = normalizeContextPath(request.getContextPath());
        CsrfMeta csrf = extractCsrfMeta(request);
        if (contextPath.isEmpty() && csrf == null) {
            return response;
        }
        String html = new String(response.body(), StandardCharsets.UTF_8);
        if (!contextPath.isEmpty()) {
            String base = ui.basePath();
            String escapedFullBase = escapeHtmlAttr(contextPath + base);
            html = html.replace("src=\"" + base + "/assets/", "src=\"" + escapedFullBase + "/assets/")
                .replace("href=\"" + base + "/assets/", "href=\"" + escapedFullBase + "/assets/");
            String oldMeta = "<meta name=\"varde-base-path\" content=\"" + base + "\" />";
            String newMeta = "<meta name=\"varde-base-path\" content=\"" + escapedFullBase + "\" />";
            if (!base.isEmpty() && html.contains(oldMeta)) {
                html = html.replace(oldMeta, newMeta);
            } else {
                html = insertBeforeHeadClose(html, newMeta);
            }
        }
        String cacheControl = response.cacheControl();
        if (csrf != null) {
            String csrfTags = "<meta name=\"_csrf\" content=\"" + escapeHtmlAttr(csrf.token()) + "\" />\n    "
                + "<meta name=\"_csrf_header\" content=\"" + escapeHtmlAttr(csrf.headerName()) + "\" />";
            html = insertBeforeHeadClose(html, csrfTags);
            cacheControl = "no-store";
        }
        return new UiResponse(response.status(), response.contentType(), html.getBytes(StandardCharsets.UTF_8), cacheControl);
    }

    private static String insertBeforeHeadClose(String html, String snippet) {
        int headClose = html.indexOf("</head>");
        if (headClose < 0) {
            return html;
        }
        return html.substring(0, headClose) + "    " + snippet + "\n  " + html.substring(headClose);
    }

    private static String normalizeContextPath(@Nullable String raw) {
        if (raw == null || raw.isBlank() || "/".equals(raw.strip())) {
            return "";
        }
        String normalized = raw.strip();
        if (normalized.startsWith("//") || normalized.contains("..") || normalized.contains("\\")) {
            return "";
        }
        if (!normalized.startsWith("/")) {
            normalized = "/" + normalized;
        }
        while (normalized.endsWith("/") && normalized.length() > 1) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return "/".equals(normalized) || normalized.startsWith("//") ? "" : normalized;
    }

    private record CsrfMeta(String headerName, String token) {}

    /**
     * Reads Spring Security's request-scoped {@code CsrfToken} attribute without requiring a compile-time
     * dependency on {@code spring-security-web}.
     */
    private static @Nullable CsrfMeta extractCsrfMeta(HttpServletRequest request) {
        Object attr = request.getAttribute("_csrf");
        if (attr == null) {
            attr = request.getAttribute(CSRF_TOKEN_CLASS);
        }
        if (attr == null) {
            return null;
        }
        Class<?> iface = findCsrfTokenInterface(attr.getClass());
        if (iface == null) {
            return null;
        }
        try {
            Method getToken = iface.getMethod("getToken");
            Method getHeaderName = iface.getMethod("getHeaderName");
            Object token = getToken.invoke(attr);
            Object headerName = getHeaderName.invoke(attr);
            if (token instanceof String t && !t.isBlank() && headerName instanceof String h && !h.isBlank()) {
                return new CsrfMeta(h, t);
            }
        } catch (ReflectiveOperationException _) {
            return null;
        }
        return null;
    }

    private static @Nullable Class<?> findCsrfTokenInterface(Class<?> type) {
        for (Class<?> c = type; c != null; c = c.getSuperclass()) {
            for (Class<?> iface : c.getInterfaces()) {
                if (CSRF_TOKEN_CLASS.equals(iface.getName())) {
                    return iface;
                }
                Class<?> nested = findCsrfTokenInterface(iface);
                if (nested != null) {
                    return nested;
                }
            }
        }
        return null;
    }

    private static String escapeHtmlAttr(String value) {
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '&' -> sb.append("&amp;");
                case '"' -> sb.append("&quot;");
                case '<' -> sb.append("&lt;");
                case '>' -> sb.append("&gt;");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    private record HostPort(String host, int port) {}

    /**
     * Blocks {@code POST} requests from other sites. {@code Sec-Fetch-Site} is the browser's own answer and no page can set it,
     * so it decides if it is there, also behind a proxy that hides the host the browser asked for. Browsers leave it out over
     * plain HTTP; then {@code Origin} has to match the host.
     */
    static boolean isAllowedOrigin(HttpServletRequest request) {
        String fetchSite = request.getHeader("Sec-Fetch-Site");
        if (fetchSite != null && !fetchSite.isBlank()) {
            String normalized = fetchSite.strip().toLowerCase(Locale.ROOT);
            if ("same-origin".equals(normalized)) {
                return true;
            }
            if (!"none".equals(normalized)) {
                return false;
            }
        }
        String origin = request.getHeader("Origin");
        if (origin == null || origin.isBlank()) {
            return true;
        }
        String trimmed = origin.strip();
        int sep = trimmed.indexOf("://");
        if (sep <= 0) {
            return false;
        }
        String scheme = trimmed.substring(0, sep).toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            return false;
        }
        if (request.isSecure() && !"https".equals(scheme)) {
            return false;
        }
        String authority = trimmed.substring(sep + 3);
        if (authority.indexOf('/') >= 0 || authority.indexOf('?') >= 0 || authority.indexOf('#') >= 0 || authority.indexOf('@') >= 0) {
            return false;
        }
        HostPort originHostPort = parseHostPort(authority, defaultPort(scheme));
        if (originHostPort == null) {
            return false;
        }

        // First compare against the servlet's effective scheme/serverName/serverPort (updated by ForwardedHeaderFilter).
        String serverScheme = request.getScheme() != null ? request.getScheme().toLowerCase(Locale.ROOT) : "http";
        String serverName = request.getServerName();
        if (serverName != null && !serverName.isBlank()) {
            HostPort serverHostPort = parseHostPort(serverName, request.getServerPort() > 0 ? request.getServerPort() : defaultPort(serverScheme));
            if (serverHostPort != null
                    && scheme.equals(serverScheme)
                    && originHostPort.host().equalsIgnoreCase(serverHostPort.host())
                    && originHostPort.port() == serverHostPort.port()) {
                return true;
            }
        }

        // Also accept a match against the raw Host header (for TLS-terminating proxies that preserve Host without ForwardedHeaderFilter).
        String hostHeader = request.getHeader("Host");
        if (hostHeader != null && !hostHeader.isBlank()) {
            HostPort expected = parseHostPort(hostHeader.strip(), defaultPort(scheme));
            if (expected != null
                    && originHostPort.host().equalsIgnoreCase(expected.host())
                    && originHostPort.port() == expected.port()) {
                return true;
            }
        }
        return false;
    }

    /** Parses {@code host[:port]} or {@code [ipv6][:port]}, allowing RFC 952/1123 and underscore hostnames. */
    private static @Nullable HostPort parseHostPort(String raw, int defaultPort) {
        if (raw.isEmpty()) {
            return null;
        }
        String host;
        String portStr = null;
        if (raw.startsWith("[")) {
            int close = raw.indexOf(']');
            if (close < 2) {
                return null;
            }
            host = raw.substring(0, close + 1);
            if (close + 1 < raw.length()) {
                if (raw.charAt(close + 1) != ':') {
                    return null;
                }
                portStr = raw.substring(close + 2);
            }
        } else {
            int colon = raw.indexOf(':');
            if (colon >= 0) {
                if (raw.indexOf(':', colon + 1) >= 0) {
                    return null; // unbracketed IPv6 with colons is invalid in Host/Origin
                }
                host = raw.substring(0, colon);
                portStr = raw.substring(colon + 1);
            } else {
                host = raw;
            }
        }
        if (host.isEmpty()) {
            return null;
        }
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if (c <= 0x20 || c >= 0x7F) {
                return null;
            }
        }
        int port = defaultPort;
        if (portStr != null) {
            if (portStr.isEmpty() || portStr.length() > 5) {
                return null;
            }
            for (int i = 0; i < portStr.length(); i++) {
                if (!Character.isDigit(portStr.charAt(i))) {
                    return null;
                }
            }
            port = Integer.parseInt(portStr);
            if (port < 1 || port > 65_535) {
                return null;
            }
        }
        return new HostPort(host, port);
    }

    private static int defaultPort(@Nullable String scheme) {
        return "https".equalsIgnoreCase(scheme) ? 443 : 80;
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

    private static ResponseEntity<byte[]> forbiddenOrigin() {
        return toResponseEntity(new UiResponse(
            403,
            "application/json; charset=utf-8",
            "{\"error\":\"forbidden_origin\"}".getBytes(StandardCharsets.UTF_8),
            "no-store"
        ));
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
