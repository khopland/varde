package io.github.khopland.varde.ui;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.engine.SqlSchema;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lightweight, zero-dependency JDK 25 virtual-thread HTTP server hosting Varde's admin API and UI.
 *
 * <p>Security defaults (H-C, H-D, M-8):
 * <ul>
 *   <li>Refuses to start on non-loopback interfaces without an explicit {@code authorizer}.</li>
 *   <li>When an {@code authorizer} is configured, enforces it on ALL {@code /api/*} read and write routes.</li>
 *   <li>When bound to loopback without an authorizer, permits read-only {@code GET /api/*} (with Host/Origin checks)
 *       and rejects all {@code POST} mutations with HTTP 403.</li>
 *   <li>Validates {@code Host} and {@code Origin} headers (blocking DNS rebinding and cross-site requests)
 *       and requires a non-blank {@code X-Varde-Csrf} header on every {@code POST}.</li>
 *   <li>Serves strict CSP ({@code script-src 'self'}) with external {@code /app.js} and zero inline JS.</li>
 *   <li>Bounds concurrent API requests with a semaphore and aggregates topic stats in a single SQL query.</li>
 * </ul>
 */
public final class VardeUiServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(VardeUiServer.class);
    private static final String HTML_RESOURCE = "/io/github/khopland/varde/ui/varde-ui.html";
    private static final String JS_RESOURCE = "/io/github/khopland/varde/ui/varde-ui.js";
    private static final String CSP_HEADER = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'";
    private static final String CSRF_HEADER = "X-Varde-Csrf";
    /** Open upper bound for outcome queries without {@code to}; any real completion time is before it. */
    private static final Instant OPEN_END = Instant.parse("9999-01-01T00:00:00Z");

    private final Varde varde;
    private final DataSource dataSource;
    private final String host;
    private final int configuredPort;
    private final @Nullable Predicate<HttpExchange> authorizer;
    private final Semaphore inFlightRequests;
    private final byte[] indexHtml;
    private final byte[] appJs;

    private @Nullable HttpServer server;
    private @Nullable ExecutorService executor;
    private volatile int boundPort;

    private VardeUiServer(Builder b) {
        this.varde = b.varde;
        this.dataSource = SqlSchema.of(varde.schema()).wrap(b.dataSource);
        this.host = b.host;
        this.configuredPort = b.port;
        this.authorizer = b.authorizer;
        this.inFlightRequests = new Semaphore(b.maxConcurrentRequests);
        this.indexHtml = loadResource(HTML_RESOURCE);
        this.appJs = loadResource(JS_RESOURCE);
    }

    public static Builder builder(Varde varde, DataSource dataSource) {
        return new Builder(varde, dataSource);
    }

    public void start() {
        if (server != null) {
            return;
        }
        if (authorizer == null && !isLoopbackHost(host)) {
            throw new IllegalStateException(
                "Refusing to start VardeUiServer on non-loopback host '" + host + "' without an explicit authorizer");
        }
        try {
            HttpServer http = HttpServer.create(new InetSocketAddress(host, configuredPort), 0);
            ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
            http.setExecutor(exec);
            http.createContext("/", this::handleRequest);
            this.boundPort = http.getAddress().getPort();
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
        return boundPort;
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
            exec.shutdown();
            try {
                if (!exec.awaitTermination(2, TimeUnit.SECONDS)) {
                    exec.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                exec.shutdownNow();
            }
        }
    }

    private void handleRequest(HttpExchange ex) throws IOException {
        boolean acquired = false;
        // Not try-with-resources: that would close the exchange before the catch blocks could send 400/500
        try {
            // H-D: Validate Host & Origin headers on every request to block DNS rebinding & cross-site requests
            if (!isAllowedHost(ex.getRequestHeaders().getFirst("Host"))
                || !isAllowedOrigin(ex.getRequestHeaders().getFirst("Origin"))) {
                sendJson(ex, 403, "{\"error\":\"forbidden_origin\"}");
                return;
            }

            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();

            if ("GET".equals(method) && ("/".equals(path) || "/index.html".equals(path))) {
                sendBytes(ex, 200, "text/html; charset=utf-8", indexHtml, false);
                return;
            }
            if ("GET".equals(method) && "/app.js".equals(path)) {
                sendBytes(ex, 200, "application/javascript; charset=utf-8", appJs, false);
                return;
            }

            if (!path.startsWith("/api/")) {
                sendJson(ex, 404, "{\"error\":\"not_found\"}");
                return;
            }

            // H-D: Enforce authorizer on ALL /api/* reads and writes; require explicit authorizer + CSRF header for POST
            if ("POST".equals(method)) {
                String csrf = ex.getRequestHeaders().getFirst(CSRF_HEADER);
                if (csrf == null || csrf.isBlank()) {
                    sendJson(ex, 403, "{\"error\":\"missing_csrf_header\"}");
                    return;
                }
                if (authorizer == null || !authorizer.test(ex)) {
                    sendJson(ex, 403, "{\"error\":\"forbidden\"}");
                    return;
                }
            } else if (authorizer != null && !authorizer.test(ex)) {
                sendJson(ex, 403, "{\"error\":\"forbidden\"}");
                return;
            }

            // M-8: Bound concurrent API requests so dashboard refreshes can never starve the DB pool
            try {
                acquired = inFlightRequests.tryAcquire(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sendJson(ex, 503, "{\"error\":\"service_unavailable\"}");
                return;
            }
            if (!acquired) {
                sendJson(ex, 503, "{\"error\":\"too_many_requests\"}");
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
            if ("GET".equals(method) && "/api/nodes".equals(path)) {
                sendJson(ex, 200, encodeNodes(varde.admin().nodes()));
                return;
            }
            if ("GET".equals(method) && "/api/tasks/search".equals(path)) {
                String ident = parseQueryParam(ex.getRequestURI().getRawQuery(), "identifier");
                if (ident == null || ident.isBlank()) {
                    sendJson(ex, 400, "{\"error\":\"missing identifier\"}");
                    return;
                }
                int limit = parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 50);
                sendJson(ex, 200, encodeTaskSummaries(varde.admin().searchByIdentifier(ident, limit)));
                return;
            }
            String attemptsId = extractMiddle(path, "/api/tasks/", "/attempts");
            if ("GET".equals(method) && attemptsId != null) {
                long id;
                try {
                    id = Long.parseLong(attemptsId);
                } catch (NumberFormatException e) {
                    sendJson(ex, 400, "{\"error\":\"bad task id\"}");
                    return;
                }
                sendJson(ex, 200, encodeAttempts(varde.admin().attemptErrors(id)));
                return;
            }
            String deadLetterTopic = extractMiddle(path, "/api/topics/", "/dead-letters");
            if ("GET".equals(method) && deadLetterTopic != null) {
                String topic = decodePathSegment(deadLetterTopic);
                int limit = parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 50);
                sendJson(ex, 200, encodeDeadLetters(varde.admin().deadLetters(topic, limit)));
                return;
            }
            String outcomeTopic = extractMiddle(path, "/api/topics/", "/outcomes");
            if ("GET".equals(method) && outcomeTopic != null) {
                String topic = decodePathSegment(outcomeTopic);
                String query = ex.getRequestURI().getRawQuery();
                int limit = parseQueryInt(query, "limit", 50);
                String outcomeParam = parseQueryParam(query, "outcome");
                VardeAdmin.Outcome outcome = outcomeParam == null || outcomeParam.isBlank()
                    ? null
                    : VardeAdmin.Outcome.valueOf(outcomeParam.toUpperCase(Locale.ROOT));
                Instant beforeAt = parseQueryInstant(query, "beforeAt");
                String beforeId = parseQueryParam(query, "beforeId");
                VardeAdmin.OutcomeCursor before = beforeAt == null
                    ? null
                    : new VardeAdmin.OutcomeCursor(beforeAt, beforeId == null ? Long.MAX_VALUE : Long.parseLong(beforeId));
                Instant from = Objects.requireNonNullElse(parseQueryInstant(query, "from"), Instant.EPOCH);
                Instant to = Objects.requireNonNullElse(parseQueryInstant(query, "to"), OPEN_END);
                sendJson(ex, 200, encodeOutcomes(varde.admin().outcomes(topic, from, to, outcome, before, limit)));
                return;
            }
            String countsTopic = extractMiddle(path, "/api/topics/", "/outcome-counts");
            if ("GET".equals(method) && countsTopic != null) {
                String query = ex.getRequestURI().getRawQuery();
                Instant from = Objects.requireNonNullElse(parseQueryInstant(query, "from"), Instant.EPOCH);
                Instant to = Objects.requireNonNullElse(parseQueryInstant(query, "to"), OPEN_END);
                sendJson(ex, 200, encodeOutcomeCounts(
                    varde.admin().outcomeCounts(decodePathSegment(countsTopic), from, to)));
                return;
            }
            String tasksTopic = extractMiddle(path, "/api/topics/", "/tasks");
            if ("GET".equals(method) && tasksTopic != null) {
                String topic = decodePathSegment(tasksTopic);
                String query = ex.getRequestURI().getRawQuery();
                String stateParam = parseQueryParam(query, "state");
                VardeAdmin.QueueState state = stateParam == null || stateParam.isBlank()
                    ? null
                    : VardeAdmin.QueueState.valueOf(stateParam.toUpperCase(Locale.ROOT));
                String afterParam = parseQueryParam(query, "after");
                long after = afterParam == null || afterParam.isBlank() ? 0L : Long.parseLong(afterParam);
                int limit = parseQueryInt(query, "limit", 50);
                sendJson(ex, 200, encodeQueuedTasks(varde.admin().queuedTasks(topic, state, after, limit)));
                return;
            }

            if ("POST".equals(method)) {
                // Bulk dead-letter actions: one bounded batch per request (limit <= 500); the dashboard repeats
                // the request until it returns 0
                String bulkReviveTopic = extractMiddle(path, "/api/topics/", "/dead-letters/revive");
                String bulkDiscardTopic = extractMiddle(path, "/api/topics/", "/dead-letters/discard");
                String bulkTopic = bulkReviveTopic != null ? bulkReviveTopic : bulkDiscardTopic;
                if (bulkTopic != null) {
                    boolean revive = bulkReviveTopic != null;
                    String topic = decodePathSegment(bulkTopic);
                    String query = ex.getRequestURI().getRawQuery();
                    String ident = parseQueryParam(query, "identifier");
                    VardeAdmin.Selector selector = VardeAdmin.Selector.builder(topic)
                        .identifier(ident == null || ident.isBlank() ? null : ident)
                        .limit(parseQueryInt(query, "limit", 500))
                        .build();
                    int n = revive
                        ? varde.admin().reviveDeadLetters(selector)
                        : varde.admin().discardDeadLetters(selector);
                    sendJson(ex, 200, "{\"" + (revive ? "revived" : "discarded") + "\":" + n + "}");
                    return;
                }
                String reviveIdStr = extractMiddle(path, "/api/dead-letters/", "/revive");
                if (reviveIdStr != null) {
                    long id = Long.parseLong(reviveIdStr);
                    int revived = varde.admin().reviveDeadLetters(id);
                    sendJson(ex, 200, "{\"revived\":" + revived + "}");
                    return;
                }
                String discardIdStr = extractMiddle(path, "/api/dead-letters/", "/discard");
                if (discardIdStr != null) {
                    long id = Long.parseLong(discardIdStr);
                    int discarded = varde.admin().discardDeadLetters(id);
                    sendJson(ex, 200, "{\"discarded\":" + discarded + "}");
                    return;
                }
                String replayIdStr = extractMiddle(path, "/api/outcomes/", "/replay");
                if (replayIdStr != null) {
                    long id = Long.parseLong(replayIdStr);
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
                String cancelIdStr = extractMiddle(path, "/api/tasks/", "/cancel");
                if (cancelIdStr != null) {
                    long id = Long.parseLong(cancelIdStr);
                    int cancelled = varde.admin().cancel(id);
                    sendJson(ex, 200, "{\"cancelled\":" + cancelled + "}");
                    return;
                }
                String runNowIdStr = extractMiddle(path, "/api/tasks/", "/run-now");
                if (runNowIdStr != null) {
                    long id = Long.parseLong(runNowIdStr);
                    int promoted = varde.admin().runNow(id);
                    sendJson(ex, 200, "{\"promoted\":" + promoted + "}");
                    return;
                }
                String pauseTopic = extractMiddle(path, "/api/topics/", "/pause");
                if (pauseTopic != null) {
                    boolean paused = varde.admin().pause(decodePathSegment(pauseTopic));
                    sendJson(ex, 200, "{\"paused\":" + paused + "}");
                    return;
                }
                String deleteTopic = extractMiddle(path, "/api/topics/", "/delete");
                if (deleteTopic != null) {
                    try {
                        Optional<VardeAdmin.DeletedTopic> deleted = varde.admin().deleteTopic(decodePathSegment(deleteTopic));
                        sendJson(ex, deleted.isPresent() ? 200 : 404, deleted
                            .map(d -> "{\"deleted\":true,\"deadLetters\":" + d.deadLetters() + ",\"outcomes\":" + d.outcomes() + "}")
                            .orElse("{\"error\":\"not_found\"}"));
                    } catch (VardeAdmin.TopicInUseException e) {
                        sendJson(ex, 409, "{\"error\":" + q(Objects.requireNonNullElse(e.getMessage(), "topic_in_use")) + "}");
                    }
                    return;
                }
                String resumeTopic = extractMiddle(path, "/api/topics/", "/resume");
                if (resumeTopic != null) {
                    boolean resumed = varde.admin().resume(decodePathSegment(resumeTopic));
                    sendJson(ex, 200, "{\"resumed\":" + resumed + "}");
                    return;
                }
            }

            sendJson(ex, 404, "{\"error\":\"not_found\"}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":\"bad_request\"}");
        } catch (RuntimeException e) {
            // Never echo raw SQL or internal error details to HTTP callers
            log.warn("Varde UI request failed: {}", e.getMessage());
            sendJson(ex, 500, "{\"error\":\"internal_error\"}");
        } finally {
            if (acquired) {
                inFlightRequests.release();
            }
            ex.close();
        }
    }

    /** M-8: Single aggregate SQL query on one connection — zero N+1 or nested pool checkouts. */
    private List<TopicRow> listTopicSummaries() {
        List<TopicRow> rows = new ArrayList<>();
        String sql = """
            SELECT t.name,
                   t.ordering,
                   COALESCE(rq.ready, 0) AS ready,
                   COALESCE(rq.active, 0) AS active,
                   COALESCE(rq.scheduled, 0) AS scheduled,
                   COALESCE(dl.dead_letter, 0) AS dead_letter,
                   t.paused_at IS NOT NULL AS paused
            FROM varde.topic t
            LEFT JOIN (
                SELECT topic_id,
                       count(*) FILTER (WHERE state = 0) AS ready,
                       count(*) FILTER (WHERE state = 1) AS active,
                       count(*) FILTER (WHERE state = 2) AS scheduled
                FROM varde.run_queue
                GROUP BY topic_id
            ) rq ON rq.topic_id = t.id
            LEFT JOIN (
                SELECT topic_id, count(*) AS dead_letter
                FROM varde.dead_letter
                GROUP BY topic_id
            ) dl ON dl.topic_id = t.id
            ORDER BY t.name ASC
            """;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String name = rs.getString(1);
                String ordering = rs.getShort(2) == 1 ? "SINGULAR" : "FIFO";
                rows.add(new TopicRow(
                    name,
                    ordering,
                    rs.getLong(3),
                    rs.getLong(4),
                    rs.getLong(5),
                    rs.getLong(6),
                    rs.getBoolean(7)
                ));
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list topics", e);
        }
    }

    private boolean isAllowedHost(@Nullable String hostHeader) {
        if (hostHeader == null || hostHeader.isBlank()) {
            return false;
        }
        String normalized = hostHeader.trim().toLowerCase(Locale.ROOT);
        int port = this.boundPort;
        String cfg = host.toLowerCase(Locale.ROOT);
        if (matchesHostPort(normalized, cfg, port)) {
            return true;
        }
        if (isLoopbackHost(host)) {
            return matchesHostPort(normalized, "127.0.0.1", port)
                || matchesHostPort(normalized, "localhost", port)
                || matchesHostPort(normalized, "[::1]", port);
        }
        return false;
    }

    private boolean isAllowedOrigin(@Nullable String originHeader) {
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
            return isAllowedHost(authority);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean matchesHostPort(String headerValue, String expectedHost, int expectedPort) {
        if (headerValue.equals(expectedHost + ":" + expectedPort)) {
            return true;
        }
        return (expectedPort == 80 || expectedPort == 443) && headerValue.equals(expectedHost);
    }

    private static boolean isLoopbackHost(String h) {
        if ("localhost".equalsIgnoreCase(h) || "127.0.0.1".equals(h) || "::1".equals(h) || "[::1]".equals(h)) {
            return true;
        }
        try {
            return InetAddress.getByName(h).isLoopbackAddress();
        } catch (UnknownHostException e) {
            return false;
        }
    }

    private static @Nullable String extractMiddle(String path, String prefix, String suffix) {
        if (path.startsWith(prefix) && path.endsWith(suffix) && path.length() > prefix.length() + suffix.length()) {
            String mid = path.substring(prefix.length(), path.length() - suffix.length());
            return mid.indexOf('/') >= 0 ? null : mid;
        }
        return null;
    }

    /** RFC 3986 path-segment percent-decoding (preserves literal '+' instead of turning it into space). */
    private static String decodePathSegment(String raw) {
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
            } else {
                byte[] utf8 = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
                out.write(utf8, 0, utf8.length);
            }
        }
        return out.toString(StandardCharsets.UTF_8);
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
                .append(",\"paused\":").append(r.paused())
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeAttempts(List<VardeAdmin.AttemptError> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.AttemptError a = list.get(i);
            sb.append("{\"attempt\":").append(a.attempt())
                .append(",\"failedAt\":").append(q(a.failedAt().toString()))
                .append(",\"node\":").append(a.node() != null ? q(a.node()) : "null")
                .append(",\"kind\":").append(q(a.kind().name()))
                .append(",\"error\":").append(a.error() != null ? q(a.error()) : "null")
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
                .append(",\"failures\":").append(o.failures())
                .append(",\"completedAt\":").append(q(o.completedAt().toString()))
                .append(",\"lastError\":").append(o.lastError() != null ? q(o.lastError()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeOutcomeCounts(VardeAdmin.OutcomeCounts counts) {
        StringBuilder sb = new StringBuilder("{\"total\":").append(counts.total());
        counts.counts().forEach((outcome, n) -> sb.append(',').append(q(outcome.name())).append(':').append(n));
        return sb.append('}').toString();
    }

    private static String encodeNodes(List<VardeAdmin.NodeInfo> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.NodeInfo n = list.get(i);
            sb.append("{\"id\":").append(n.id())
                .append(",\"name\":").append(q(n.name()))
                .append(",\"alive\":").append(n.alive())
                .append(",\"startedAt\":").append(q(n.startedAt().toString()))
                .append(",\"heartbeatAt\":").append(q(n.heartbeatAt().toString()))
                .append(",\"expiresAt\":").append(q(n.expiresAt().toString()))
                .append(",\"stoppedAt\":").append(n.stoppedAt() != null ? q(n.stoppedAt().toString()) : "null")
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeQueuedTasks(List<VardeAdmin.QueuedTask> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.QueuedTask t = list.get(i);
            sb.append("{\"taskId\":").append(t.taskId())
                .append(",\"identifier\":").append(q(t.identifier()))
                .append(",\"state\":").append(q(t.state().name()))
                .append(",\"priority\":").append(t.priority())
                .append(",\"claims\":").append(t.claims())
                .append(",\"failures\":").append(t.failures())
                .append(",\"runAt\":").append(q(t.runAt().toString()))
                .append(",\"node\":").append(t.nodeName() != null ? q(t.nodeName()) : "null")
                .append(",\"progress\":").append(t.progress() != null ? t.progress().toString() : "null")
                .append(",\"cancelRequested\":").append(t.cancelRequestedAt() != null)
                .append('}');
        }
        return sb.append(']').toString();
    }

    private static String encodeTaskSummaries(List<VardeAdmin.TaskSummary> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            VardeAdmin.TaskSummary t = list.get(i);
            sb.append("{\"taskId\":").append(t.taskId())
                .append(",\"topic\":").append(q(t.topic()))
                .append(",\"identifier\":").append(q(t.identifier()))
                .append(",\"state\":").append(q(t.state()))
                .append(",\"claims\":").append(t.claims())
                .append(",\"failures\":").append(t.failures())
                .append(",\"createdAt\":").append(q(t.createdAt().toString()))
                .append(",\"completedAt\":").append(t.completedAt() != null ? q(t.completedAt().toString()) : "null")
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
        sendBytes(ex, status, "application/json; charset=utf-8", json.getBytes(StandardCharsets.UTF_8), true);
    }

    private static void sendBytes(HttpExchange ex, int status, String contentType, byte[] body, boolean noStore) throws IOException {
        Headers h = ex.getResponseHeaders();
        h.set("Content-Type", contentType);
        h.set("X-Content-Type-Options", "nosniff");
        h.set("X-Frame-Options", "DENY");
        h.set("Referrer-Policy", "no-referrer");
        h.set("Content-Security-Policy", CSP_HEADER);
        if (noStore) {
            h.set("Cache-Control", "no-store");
        }
        ex.sendResponseHeaders(status, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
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

    private static @Nullable Instant parseQueryInstant(@Nullable String query, String key) {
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

    private static int parseQueryInt(@Nullable String query, String key, int defaultValue) {
        String v = parseQueryParam(query, key);
        return v != null ? Math.clamp(Integer.parseInt(v), 1, 500) : defaultValue;
    }

    private static byte[] loadResource(String path) {
        try (InputStream in = VardeUiServer.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new VardeException("Missing UI resource: " + path);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load UI resource: " + path, e);
        }
    }

    private record TopicRow(String name, String ordering, long ready, long active, long scheduled, long deadLetter, boolean paused) {}

    public static final class Builder {
        private final Varde varde;
        private final DataSource dataSource;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable Predicate<HttpExchange> authorizer;
        private int maxConcurrentRequests = 8;

        private Builder(Varde varde, DataSource dataSource) {
            this.varde = Objects.requireNonNull(varde, "varde");
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        public Builder host(String host) {
            this.host = Objects.requireNonNull(host, "host");
            return this;
        }

        public Builder port(int port) {
            if (port < 0 || port > 65535) {
                throw new IllegalArgumentException("port must be in [0, 65535]");
            }
            this.port = port;
            return this;
        }

        public Builder maxConcurrentRequests(int maxConcurrentRequests) {
            if (maxConcurrentRequests < 1) {
                throw new IllegalArgumentException("maxConcurrentRequests must be >= 1");
            }
            this.maxConcurrentRequests = maxConcurrentRequests;
            return this;
        }

        public Builder authorizer(Predicate<HttpExchange> authorizer) {
            this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
            return this;
        }

        public VardeUiServer build() {
            return new VardeUiServer(this);
        }
    }
}
