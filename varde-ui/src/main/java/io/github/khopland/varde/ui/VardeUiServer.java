package io.github.khopland.varde.ui;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Predicate;
import javax.sql.DataSource;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeHealth;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.jspecify.annotations.Nullable;

/**
 * Lightweight, zero-dependency JDK 25 virtual-thread HTTP server hosting Varde's admin API and UI.
 */
public final class VardeUiServer implements AutoCloseable {

    private static final String HTML_RESOURCE = "/io/github/khopland/varde/ui/varde-ui.html";

    private final Varde varde;
    private final DataSource dataSource;
    private final String host;
    private final int configuredPort;
    private final Predicate<HttpExchange> mutationAuthorizer;
    private final byte[] indexHtml;

    private @Nullable HttpServer server;
    private @Nullable ExecutorService executor;

    private VardeUiServer(Builder b) {
        this.varde = b.varde;
        this.dataSource = b.dataSource;
        this.host = b.host;
        this.configuredPort = b.port;
        this.mutationAuthorizer = b.mutationAuthorizer;
        this.indexHtml = loadHtml();
    }

    public static Builder builder(Varde varde, DataSource dataSource) {
        return new Builder(varde, dataSource);
    }

    public void start() {
        if (server != null) {
            return;
        }
        try {
            HttpServer http = HttpServer.create(new InetSocketAddress(host, configuredPort), 0);
            ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
            http.setExecutor(exec);
            http.createContext("/", this::handleRequest);
            http.start();
            this.server = http;
            this.executor = exec;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start Varde UI server", e);
        }
    }

    public int port() {
        HttpServer s = this.server;
        if (s == null) {
            throw new IllegalStateException("VardeUiServer has not been started");
        }
        return s.getAddress().getPort();
    }

    @Override
    public void close() {
        HttpServer s = this.server;
        this.server = null;
        if (s != null) {
            s.stop(0);
        }
        ExecutorService exec = this.executor;
        this.executor = null;
        if (exec != null) {
            exec.shutdownNow();
        }
    }

    private void handleRequest(HttpExchange ex) throws IOException {
        try (ex) {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();

            if ("GET".equals(method) && ("/".equals(path) || "/index.html".equals(path))) {
                sendBytes(ex, 200, "text/html; charset=utf-8", indexHtml);
                return;
            }
            if ("GET".equals(method) && "/api/health".equals(path)) {
                sendJson(ex, 200, encodeHealth(varde.health()));
                return;
            }
            if ("GET".equals(method) && "/api/topics".equals(path)) {
                sendJson(ex, 200, encodeTopics(listTopicSummaries()));
                return;
            }
            if ("GET".equals(method) && path.startsWith("/api/topics/") && path.endsWith("/dead-letters")) {
                String topic = decodeSegment(path.substring("/api/topics/".length(), path.length() - "/dead-letters".length()));
                int limit = parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 50);
                sendJson(ex, 200, encodeDeadLetters(varde.admin().deadLetters(topic, limit)));
                return;
            }
            if ("GET".equals(method) && path.startsWith("/api/topics/") && path.endsWith("/outcomes")) {
                String topic = decodeSegment(path.substring("/api/topics/".length(), path.length() - "/outcomes".length()));
                int limit = parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 50);
                sendJson(ex, 200, encodeOutcomes(varde.admin().recentOutcomes(TopicRef.of(topic, byte[].class), limit)));
                return;
            }

            // Mutating endpoints check authorizer
            if ("POST".equals(method)) {
                if (!mutationAuthorizer.test(ex)) {
                    sendJson(ex, 403, "{\"error\":\"forbidden\"}");
                    return;
                }
                if (path.startsWith("/api/dead-letters/") && path.endsWith("/revive")) {
                    long id = Long.parseLong(path.substring("/api/dead-letters/".length(), path.length() - "/revive".length()));
                    int revived = varde.admin().reviveDeadLetters(id);
                    sendJson(ex, 200, "{\"revived\":" + revived + "}");
                    return;
                }
                if (path.startsWith("/api/outcomes/") && path.endsWith("/replay")) {
                    long id = Long.parseLong(path.substring("/api/outcomes/".length(), path.length() - "/replay".length()));
                    String completedAtStr = parseQueryParam(ex.getRequestURI().getRawQuery(), "completedAt");
                    if (completedAtStr == null) {
                        sendJson(ex, 400, "{\"error\":\"missing completedAt\"}");
                        return;
                    }
                    Optional<Long> newId = varde.admin().replay(id, Instant.parse(completedAtStr));
                    sendJson(ex, newId.isPresent() ? 200 : 404,
                        newId.map(v -> "{\"replayedTaskId\":" + v + "}").orElse("{\"error\":\"not_found\"}"));
                    return;
                }
                if (path.startsWith("/api/tasks/") && path.endsWith("/cancel")) {
                    long id = Long.parseLong(path.substring("/api/tasks/".length(), path.length() - "/cancel".length()));
                    int cancelled = varde.admin().cancel(id);
                    sendJson(ex, 200, "{\"cancelled\":" + cancelled + "}");
                    return;
                }
            }

            sendJson(ex, 404, "{\"error\":\"not_found\"}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":" + q(e.getMessage() != null ? e.getMessage() : "bad_request") + "}");
        } catch (RuntimeException e) {
            sendJson(ex, 500, "{\"error\":" + q(e.getMessage() != null ? e.getMessage() : "internal_error") + "}");
        }
    }

    private List<TopicRow> listTopicSummaries() {
        List<TopicRow> rows = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT name, ordering FROM varde.topic ORDER BY name ASC");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String name = rs.getString(1);
                String ordering = rs.getShort(2) == 1 ? "SINGULAR" : "FIFO";
                VardeAdmin.TopicStats stats = varde.admin().stats(name);
                rows.add(new TopicRow(name, ordering, stats.ready(), stats.active(), stats.scheduled(), stats.deadLetter()));
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list topics", e);
        }
    }

    private static String encodeHealth(VardeHealth h) {
        return "{\"status\":" + q(h.status().name())
            + ",\"nodeId\":" + h.nodeId()
            + ",\"running\":" + h.running()
            + ",\"fenced\":" + h.fenced()
            + ",\"lastHeartbeatOk\":" + h.lastHeartbeatOk()
            + ",\"missingPartitions\":" + encodeStringList(h.missingPartitions())
            + ",\"topicConfigDrifts\":" + encodeStringList(h.topicConfigDrifts())
            + "}";
    }

    private static String encodeTopics(List<TopicRow> rows) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            TopicRow r = rows.get(i);
            sb.append("{\"name\":").append(q(r.name()))
                .append(",\"ordering\":").append(q(r.ordering()))
                .append(",\"ready\":").append(r.ready())
                .append(",\"active\":").append(r.active())
                .append(",\"scheduled\":").append(r.scheduled())
                .append(",\"deadLetter\":").append(r.deadLetter())
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeDeadLetters(List<VardeAdmin.DeadLetterTask> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.DeadLetterTask d = list.get(i);
            sb.append("{\"taskId\":").append(d.taskId())
                .append(",\"identifier\":").append(q(d.identifier()))
                .append(",\"failures\":").append(d.failures())
                .append(",\"deadAt\":").append(q(d.deadAt().toString()))
                .append(",\"lastError\":").append(d.lastError() != null ? q(d.lastError()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeOutcomes(List<VardeAdmin.CompletedTask> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.CompletedTask o = list.get(i);
            sb.append("{\"taskId\":").append(o.taskId())
                .append(",\"identifier\":").append(q(o.identifier()))
                .append(",\"outcome\":").append(q(o.outcome().name()))
                .append(",\"completedAt\":").append(q(o.completedAt().toString()))
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeStringList(List<String> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(q(list.get(i)));
        }
        return sb.append(']').toString();
    }

    private static String q(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 4);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        sendBytes(ex, status, "application/json; charset=utf-8", json.getBytes(StandardCharsets.UTF_8));
    }

    private static void sendBytes(HttpExchange ex, int status, String contentType, byte[] body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", contentType);
        ex.sendResponseHeaders(status, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    private static String decodeSegment(String raw) {
        return URLDecoder.decode(raw, StandardCharsets.UTF_8);
    }

    private static @Nullable String parseQueryParam(@Nullable String query, String key) {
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

    private static int parseQueryInt(@Nullable String query, String key, int defaultValue) {
        String v = parseQueryParam(query, key);
        return v != null ? Math.clamp(Integer.parseInt(v), 1, 500) : defaultValue;
    }

    private static byte[] loadHtml() {
        try (InputStream in = VardeUiServer.class.getResourceAsStream(HTML_RESOURCE)) {
            if (in == null) {
                throw new VardeException("Missing UI resource: " + HTML_RESOURCE);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load UI HTML", e);
        }
    }

    private record TopicRow(String name, String ordering, long ready, long active, long scheduled, long deadLetter) {}

    public static final class Builder {
        private final Varde varde;
        private final DataSource dataSource;
        private String host = "127.0.0.1";
        private int port = 8085;
        private Predicate<HttpExchange> mutationAuthorizer = _ -> true;

        private Builder(Varde varde, DataSource dataSource) {
            this.varde = Objects.requireNonNull(varde, "varde");
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        public Builder host(String host) {
            this.host = Objects.requireNonNull(host, "host");
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder authorizer(Predicate<HttpExchange> mutationAuthorizer) {
            this.mutationAuthorizer = Objects.requireNonNull(mutationAuthorizer, "mutationAuthorizer");
            return this;
        }

        public VardeUiServer build() {
            return new VardeUiServer(this);
        }
    }
}
