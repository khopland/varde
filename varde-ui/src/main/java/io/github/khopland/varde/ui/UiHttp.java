package io.github.khopland.varde.ui;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;

import io.github.khopland.varde.VardeException;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.Nullable;

/** HTTP security checks, URL/query parsing, and response helpers for {@link VardeUiServer}. */
final class UiHttp {

    private static final String CSP_HEADER =
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self' data:; frame-ancestors 'none'";

    private UiHttp() {}

    static boolean isAllowedHost(@Nullable String hostHeader, String configuredHost, int boundPort) {
        return isAllowedHost(hostHeader, configuredHost, isLoopbackHost(configuredHost), boundPort);
    }

    static boolean isAllowedHost(
        @Nullable String hostHeader, String configuredHost, boolean configuredIsLoopback, int boundPort
    ) {
        if (hostHeader == null || hostHeader.isBlank()) {
            return false;
        }
        String normalized = hostHeader.trim().toLowerCase(Locale.ROOT);
        String cfg = configuredHost.toLowerCase(Locale.ROOT);
        if (matchesHostPort(normalized, cfg, boundPort)) {
            return true;
        }
        if (configuredIsLoopback) {
            return matchesHostPort(normalized, "127.0.0.1", boundPort)
                || matchesHostPort(normalized, "localhost", boundPort)
                || matchesHostPort(normalized, "[::1]", boundPort);
        }
        return false;
    }

    static boolean isAllowedOrigin(@Nullable String originHeader, String configuredHost, int boundPort) {
        return isAllowedOrigin(originHeader, configuredHost, isLoopbackHost(configuredHost), boundPort);
    }

    static boolean isAllowedOrigin(
        @Nullable String originHeader, String configuredHost, boolean configuredIsLoopback, int boundPort
    ) {
        if (originHeader == null || originHeader.isBlank()) {
            return true;
        }
        try {
            URI uri = URI.create(originHeader.trim());
            String scheme = uri.getScheme();
            if (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme)) {
                return false;
            }
            String originHost = uri.getHost();
            if (originHost == null) {
                return false;
            }
            int originPort = uri.getPort();
            String authority = originPort > 0 ? originHost + ":" + originPort : originHost;
            return isAllowedHost(authority, configuredHost, configuredIsLoopback, boundPort);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static boolean isLoopbackHost(String h) {
        if ("localhost".equalsIgnoreCase(h) || "127.0.0.1".equals(h) || "::1".equals(h) || "[::1]".equals(h)) {
            return true;
        }
        try {
            return InetAddress.getByName(h).isLoopbackAddress();
        } catch (UnknownHostException e) {
            return false;
        }
    }

    static @Nullable String extractMiddle(String path, String prefix, String suffix) {
        if (path.startsWith(prefix) && path.endsWith(suffix) && path.length() > prefix.length() + suffix.length()) {
            String mid = path.substring(prefix.length(), path.length() - suffix.length());
            return mid.indexOf('/') >= 0 ? null : mid;
        }
        return null;
    }

    /** RFC 3986 path-segment percent-decoding (preserves literal '+' instead of turning it into space). */
    static String decodePathSegment(String raw) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '%') {
                if (i + 2 >= raw.length()) {
                    throw new IllegalArgumentException("Incomplete percent escape in path");
                }
                int hi = hexDigit(raw.charAt(i + 1));
                int lo = hexDigit(raw.charAt(i + 2));
                if (hi < 0 || lo < 0) {
                    throw new IllegalArgumentException("Invalid percent escape in path");
                }
                out.write((hi << 4) | lo);
                i += 2;
            } else if (c < 0x80) {
                out.write(c);
            } else {
                byte[] utf8 = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
                out.write(utf8, 0, utf8.length);
            }
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        sendBytes(ex, status, "application/json; charset=utf-8", json.getBytes(StandardCharsets.UTF_8), true);
    }

    static void sendBytes(HttpExchange ex, int status, String contentType, byte[] body, boolean noStore) throws IOException {
        sendBytes(ex, status, contentType, body, noStore ? "no-store" : null);
    }

    static void sendBytes(
        HttpExchange ex, int status, String contentType, byte[] body, @Nullable String cacheControl
    ) throws IOException {
        Headers h = ex.getResponseHeaders();
        h.set("Content-Type", contentType);
        h.set("X-Content-Type-Options", "nosniff");
        h.set("X-Frame-Options", "DENY");
        h.set("Referrer-Policy", "no-referrer");
        h.set("Content-Security-Policy", CSP_HEADER);
        if (cacheControl != null) {
            h.set("Cache-Control", cacheControl);
        }
        ex.sendResponseHeaders(status, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    static String contentTypeForPath(String path) {
        if (path.endsWith(".js") || path.endsWith(".mjs")) {
            return "application/javascript; charset=utf-8";
        }
        if (path.endsWith(".css")) {
            return "text/css; charset=utf-8";
        }
        if (path.endsWith(".html")) {
            return "text/html; charset=utf-8";
        }
        if (path.endsWith(".svg")) {
            return "image/svg+xml";
        }
        if (path.endsWith(".png")) {
            return "image/png";
        }
        if (path.endsWith(".ico")) {
            return "image/x-icon";
        }
        if (path.endsWith(".woff2")) {
            return "font/woff2";
        }
        if (path.endsWith(".json") || path.endsWith(".map")) {
            return "application/json; charset=utf-8";
        }
        return "application/octet-stream";
    }

    static byte @Nullable [] loadResourceOrNull(String path) {
        try (InputStream in = VardeUiServer.class.getResourceAsStream(path)) {
            if (in == null) {
                return null;
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load UI resource: " + path, e);
        }
    }

    static @Nullable String parseQueryParam(@Nullable String query, String key) {
        if (query == null || query.isEmpty()) {
            return null;
        }
        for (String pair : query.split("&", -1)) {
            int eq = pair.indexOf('=');
            if (eq > 0 && pair.substring(0, eq).equals(key)) {
                return URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    static @Nullable Instant parseQueryInstant(@Nullable String query, String key) {
        String v = parseQueryParam(query, key);
        if (v == null || v.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(v);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Bad instant for " + key, e);
        }
    }

    static int parseQueryInt(@Nullable String query, String key, int defaultValue) {
        String v = parseQueryParam(query, key);
        return v != null ? Math.clamp(Integer.parseInt(v), 1, 500) : defaultValue;
    }

    static byte[] loadResource(String path) {
        try (InputStream in = VardeUiServer.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new VardeException("Missing UI resource: " + path);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load UI resource: " + path, e);
        }
    }

    private static boolean matchesHostPort(String headerValue, String expectedHost, int expectedPort) {
        if (headerValue.equals(expectedHost + ":" + expectedPort)) {
            return true;
        }
        return (expectedPort == 80 || expectedPort == 443) && headerValue.equals(expectedHost);
    }

    private static int hexDigit(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return 10 + (c - 'a');
        }
        if (c >= 'A' && c <= 'F') {
            return 10 + (c - 'A');
        }
        return -1;
    }
}
