package io.github.khopland.varde.ui;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.TopicFamilySync;
import io.github.khopland.varde.engine.VardeEngine;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lightweight, zero-dependency JDK 25 virtual-thread HTTP server hosting Varde's admin API and UI.
 *
 * <p>Security defaults:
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
    private static final String STATIC_PREFIX = "/io/github/khopland/varde/ui/static";
    private static final String LEGACY_HTML_RESOURCE = "/io/github/khopland/varde/ui/varde-ui.html";
    private static final String LEGACY_JS_RESOURCE = "/io/github/khopland/varde/ui/varde-ui.js";
    private static final String CSRF_HEADER = "X-Varde-Csrf";
    private static final Instant OPEN_END = Instant.parse("9999-01-01T00:00:00Z");
    private static final Duration DEFAULT_OUTCOMES_WINDOW = Duration.ofDays(7);
    private static final Duration DEFAULT_COUNTS_WINDOW = Duration.ofHours(24);
    private static final int UI_QUERY_TIMEOUT_SECONDS = 5;

    private final Varde varde;
    private final DataSource dataSource;
    private final @Nullable FlowsUiEndpoint flowsEndpoint;
    private final String host;
    private final boolean configuredIsLoopback;
    private final int configuredPort;
    private final @Nullable Predicate<HttpExchange> authorizer;
    private final Function<HttpExchange, @Nullable String> actorResolver;
    private final Semaphore inFlightRequests;
    private final byte[] indexHtml;
    private final boolean hasModernBundle;
    private final byte @Nullable [] legacyAppJs;
    private final ConcurrentHashMap<String, byte[]> staticCache = new ConcurrentHashMap<>();
    private final AtomicReference<@Nullable CompletableFuture<List<UiJson.TopicRow>>> topicsInFlight = new AtomicReference<>();

    private @Nullable HttpServer server;
    private @Nullable ExecutorService executor;
    private volatile int boundPort;

    private VardeUiServer(Builder b) {
        this.varde = b.varde;
        this.dataSource = SqlSchema.of(varde.schema()).wrap(b.dataSource);
        this.flowsEndpoint = b.flowsEndpoint;
        this.host = b.host;
        this.configuredIsLoopback = UiHttp.isLoopbackHost(b.host);
        this.configuredPort = b.port;
        this.authorizer = b.authorizer;
        this.actorResolver = b.actorResolver;
        this.inFlightRequests = new Semaphore(b.maxConcurrentRequests);
        byte[] modernIndex = UiHttp.loadResourceOrNull(STATIC_PREFIX + "/index.html");
        if (modernIndex != null) {
            this.indexHtml = modernIndex;
            this.hasModernBundle = true;
            this.legacyAppJs = UiHttp.loadResourceOrNull(LEGACY_JS_RESOURCE);
        } else {
            this.indexHtml = UiHttp.loadResource(LEGACY_HTML_RESOURCE);
            this.hasModernBundle = false;
            this.legacyAppJs = UiHttp.loadResource(LEGACY_JS_RESOURCE);
        }
    }

    public static Builder builder(Varde varde, DataSource dataSource) {
        return new Builder(varde, dataSource);
    }

    public void start() {
        if (server != null) {
            return;
        }
        if (authorizer == null && !configuredIsLoopback) {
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
            // Validate Host & Origin headers on every request to block DNS rebinding & cross-site requests
            if (!UiHttp.isAllowedHost(ex.getRequestHeaders().getFirst("Host"), host, configuredIsLoopback, boundPort)
                || !UiHttp.isAllowedOrigin(ex.getRequestHeaders().getFirst("Origin"), host, configuredIsLoopback, boundPort)) {
                UiHttp.sendJson(ex, 403, "{\"error\":\"forbidden_origin\"}");
                return;
            }

            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();

            if (!path.startsWith("/api/")) {
                if ("GET".equals(method) && serveStatic(ex, path)) {
                    return;
                }
                UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                return;
            }

            // Enforce authorizer on ALL /api/* reads and writes; require explicit authorizer + CSRF header for POST
            if ("POST".equals(method)) {
                String csrf = ex.getRequestHeaders().getFirst(CSRF_HEADER);
                if (csrf == null || csrf.isBlank()) {
                    UiHttp.sendJson(ex, 403, "{\"error\":\"missing_csrf_header\"}");
                    return;
                }
                if (authorizer == null || !authorizer.test(ex)) {
                    UiHttp.sendJson(ex, 403, "{\"error\":\"forbidden\"}");
                    return;
                }
            } else if (authorizer != null && !authorizer.test(ex)) {
                UiHttp.sendJson(ex, 403, "{\"error\":\"forbidden\"}");
                return;
            }

            // Bound concurrent API requests so dashboard refreshes can never starve the DB pool
            try {
                acquired = inFlightRequests.tryAcquire(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                UiHttp.sendJson(ex, 503, "{\"error\":\"service_unavailable\"}");
                return;
            }
            if (!acquired) {
                UiHttp.sendJson(ex, 503, "{\"error\":\"too_many_requests\"}");
                return;
            }

            if ("GET".equals(method) && ((flowsEndpoint != null && flowsEndpoint.handleGet(ex, path))
                    || handleGet(ex, path))) {
                return;
            }
            if ("POST".equals(method) && ((flowsEndpoint != null && flowsEndpoint.handlePost(ex, path))
                    || handlePost(ex, path))) {
                return;
            }
            UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
        } catch (IllegalArgumentException e) {
            UiHttp.sendJson(ex, 400, "{\"error\":\"bad_request\"}");
        } catch (RuntimeException e) {
            // Never echo raw SQL or internal error details to HTTP callers
            log.warn("Varde UI request failed: {}", e.getMessage());
            UiHttp.sendJson(ex, 500, "{\"error\":\"internal_error\"}");
        } finally {
            if (acquired) {
                inFlightRequests.release();
            }
            ex.close();
        }
    }

    private boolean serveStatic(HttpExchange ex, String path) throws IOException {
        if ("/".equals(path) || "/index.html".equals(path)) {
            UiHttp.sendBytes(ex, 200, "text/html; charset=utf-8", indexHtml, "no-cache");
            return true;
        }
        if ("/app.js".equals(path) && legacyAppJs != null) {
            UiHttp.sendBytes(ex, 200, "application/javascript; charset=utf-8", legacyAppJs, "no-cache");
            return true;
        }
        if (!hasModernBundle) {
            return false;
        }
        if (path.contains("..") || path.contains("\\")) {
            return false;
        }
        byte[] asset = loadStaticAsset(path);
        if (asset != null) {
            String cache = path.startsWith("/assets/") ? "public, max-age=31536000, immutable" : "no-cache";
            UiHttp.sendBytes(ex, 200, UiHttp.contentTypeForPath(path), asset, cache);
            return true;
        }
        // Client-side SPA routes (no file extension) fall back to index.html
        int lastSlash = path.lastIndexOf('/');
        String lastSeg = lastSlash >= 0 ? path.substring(lastSlash + 1) : path;
        if (!lastSeg.contains(".")) {
            UiHttp.sendBytes(ex, 200, "text/html; charset=utf-8", indexHtml, "no-cache");
            return true;
        }
        return false;
    }

    private byte @Nullable [] loadStaticAsset(String path) {
        byte[] cached = staticCache.get(path);
        if (cached != null) {
            return cached;
        }
        byte[] loaded = UiHttp.loadResourceOrNull(STATIC_PREFIX + path);
        if (loaded != null && staticCache.size() < 256) {
            staticCache.putIfAbsent(path, loaded);
        }
        return loaded;
    }

    private boolean handleGet(HttpExchange ex, String path) throws IOException {
        if ("/api/capabilities".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.capabilities(
                UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null, flowsEndpoint != null)));
            return true;
        }
        if ("/api/health".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.health(varde.health()));
            return true;
        }
        if ("/api/topics".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.topics(listTopicSummariesCoalesced()));
            return true;
        }
        if ("/api/families".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.families(listFamilies()));
            return true;
        }
        if ("/api/snapshots".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.snapshots(varde.admin().queueSnapshots()));
            return true;
        }
        if ("/api/index-stats".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.indexStats(varde.admin().indexStats()));
            return true;
        }
        if ("/api/rate-limits".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.rateLimits(varde.admin().rateLimits()));
            return true;
        }
        if ("/api/nodes".equals(path)) {
            UiHttp.sendJson(ex, 200, UiJson.nodes(varde.admin().nodes()));
            return true;
        }
        if ("/api/batches".equals(path)) {
            int limit = UiHttp.parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 50);
            UiHttp.sendJson(ex, 200, UiJson.batches(UiQueries.listBatches(dataSource, limit)));
            return true;
        }
        if (path.startsWith("/api/batches/") && path.indexOf('/', "/api/batches/".length()) < 0) {
            long batchId = parseId(path.substring("/api/batches/".length()));
            UiQueries.BatchSummaryRow batch = UiQueries.findBatch(dataSource, batchId);
            if (batch == null) {
                UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                return true;
            }
            int limit = UiHttp.parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 200);
            UiHttp.sendJson(ex, 200, UiJson.batchDetail(batch, UiQueries.listBatchChildren(dataSource, batchId, limit)));
            return true;
        }
        if ("/api/flows/counts".equals(path)) {
            UiQueries.Capabilities caps = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null);
            if (!caps.flow()) {
                UiHttp.sendJson(ex, 200, "[]");
                return true;
            }
            UiHttp.sendJson(ex, 200, UiJson.flowCounts(UiQueries.listFlowCounts(dataSource)));
            return true;
        }
        if ("/api/flows".equals(path)) {
            UiQueries.Capabilities caps = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null);
            if (!caps.flow()) {
                UiHttp.sendJson(ex, 200, "[]");
                return true;
            }
            String query = ex.getRequestURI().getRawQuery();
            String workflow = UiHttp.parseQueryParam(query, "workflow");
            Integer statusCode = UiQueries.parseFlowStatusCode(UiHttp.parseQueryParam(query, "status"));
            String key = UiHttp.parseQueryParam(query, "key");
            int limit = UiHttp.parseQueryInt(query, "limit", 50);
            UiHttp.sendJson(ex, 200, UiJson.flowRuns(UiQueries.listFlowRuns(dataSource, workflow, statusCode, key, limit)));
            return true;
        }
        if (path.startsWith("/api/flows/") && path.indexOf('/', "/api/flows/".length()) < 0) {
            UiQueries.Capabilities caps = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null);
            if (!caps.flow()) {
                UiHttp.sendJson(ex, 404, "{\"error\":\"flow_not_enabled\"}");
                return true;
            }
            UUID runId = UUID.fromString(path.substring("/api/flows/".length()));
            UiQueries.FlowRunDetail detail = UiQueries.loadFlowRunDetail(dataSource, runId);
            if (detail == null) {
                UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                return true;
            }
            UiHttp.sendJson(ex, 200, UiJson.flowRunDetail(detail));
            return true;
        }
        if ("/api/feeds".equals(path)) {
            UiQueries.Capabilities caps = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null);
            if (!caps.feed()) {
                UiHttp.sendJson(ex, 200, "[]");
                return true;
            }
            UiHttp.sendJson(ex, 200, UiJson.feeds(UiQueries.listFeeds(dataSource)));
            return true;
        }
        if (path.startsWith("/api/feeds/") && path.indexOf('/', "/api/feeds/".length()) < 0) {
            UiQueries.Capabilities caps = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null);
            if (!caps.feed()) {
                UiHttp.sendJson(ex, 404, "{\"error\":\"feed_not_enabled\"}");
                return true;
            }
            String feedName = UiHttp.decodePathSegment(path.substring("/api/feeds/".length()));
            UiQueries.FeedDetail detail = UiQueries.loadFeedDetail(dataSource, feedName);
            if (detail == null) {
                UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                return true;
            }
            UiHttp.sendJson(ex, 200, UiJson.feedDetail(detail));
            return true;
        }
        if ("/api/schedules".equals(path)) {
            UiQueries.Capabilities caps = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null);
            if (!caps.recurring()) {
                UiHttp.sendJson(ex, 200, "[]");
                return true;
            }
            UiHttp.sendJson(ex, 200, UiJson.schedules(UiQueries.listSchedules(dataSource)));
            return true;
        }
        if ("/api/tasks/search".equals(path)) {
            String query = ex.getRequestURI().getRawQuery();
            String ident = UiHttp.parseQueryParam(query, "identifier");
            if (ident == null || ident.isBlank()) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"missing identifier\"}");
                return true;
            }
            int limit = UiHttp.parseQueryInt(query, "limit", 50);
            UiHttp.sendJson(ex, 200, UiJson.taskSummaries(varde.admin().searchByIdentifier(ident, limit)));
            return true;
        }
        String lineageId = UiHttp.extractMiddle(path, "/api/tasks/", "/lineage");
        if (lineageId != null) {
            long id = parseId(lineageId);
            int limit = UiHttp.parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 500);
            UiHttp.sendJson(ex, 200, UiJson.taskSummaries(varde.admin().lineage(id, limit)));
            return true;
        }
        String attemptsId = UiHttp.extractMiddle(path, "/api/tasks/", "/attempts");
        if (attemptsId != null) {
            long id = parseId(attemptsId);
            UiHttp.sendJson(ex, 200, UiJson.attempts(varde.admin().attemptErrors(id)));
            return true;
        }
        if (path.startsWith("/api/tasks/") && path.indexOf('/', "/api/tasks/".length()) < 0) {
            long id = parseId(path.substring("/api/tasks/".length()));
            Optional<VardeAdmin.TaskSummary> summary = varde.admin().find(id);
            if (summary.isEmpty()) {
                UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
                return true;
            }
            boolean hasFlow = UiQueries.detectCapabilities(dataSource, varde.schema(), authorizer != null).flow();
            UiQueries.TaskPayload payload = UiQueries.loadTaskPayload(dataSource, id, summary.get().createdAt(), hasFlow);
            UiHttp.sendJson(ex, 200, UiJson.taskDetail(summary.get(), payload));
            return true;
        }
        String previewTopic = UiHttp.extractMiddle(path, "/api/topics/", "/preview");
        if (previewTopic != null) {
            String topic = UiHttp.decodePathSegment(previewTopic);
            String query = ex.getRequestURI().getRawQuery();
            String scopeParam = UiHttp.parseQueryParam(query, "scope");
            VardeAdmin.SelectorScope scope = scopeParam == null || scopeParam.isBlank()
                ? VardeAdmin.SelectorScope.DEAD_LETTER
                : VardeAdmin.SelectorScope.valueOf(scopeParam.toUpperCase(Locale.ROOT));
            VardeAdmin.Selector sel = buildSelectorFromQuery(topic, query, 20);
            long count = varde.admin().count(scope, sel);
            List<VardeAdmin.TaskSummary> samples = count > 0 ? varde.admin().preview(scope, sel) : List.of();
            UiHttp.sendJson(ex, 200, UiJson.preview(count, samples));
            return true;
        }
        String deadLetterTopic = UiHttp.extractMiddle(path, "/api/topics/", "/dead-letters");
        if (deadLetterTopic != null) {
            String topic = UiHttp.decodePathSegment(deadLetterTopic);
            int limit = UiHttp.parseQueryInt(ex.getRequestURI().getRawQuery(), "limit", 50);
            UiHttp.sendJson(ex, 200, UiJson.deadLetterRows(listDeadLetterSummaries(topic, limit)));
            return true;
        }
        String outcomeTopic = UiHttp.extractMiddle(path, "/api/topics/", "/outcomes");
        if (outcomeTopic != null) {
            String topic = UiHttp.decodePathSegment(outcomeTopic);
            String query = ex.getRequestURI().getRawQuery();
            int limit = UiHttp.parseQueryInt(query, "limit", 50);
            String outcomeParam = UiHttp.parseQueryParam(query, "outcome");
            VardeAdmin.Outcome outcome = outcomeParam == null || outcomeParam.isBlank()
                ? null
                : VardeAdmin.Outcome.valueOf(outcomeParam.toUpperCase(Locale.ROOT));
            Instant beforeAt = UiHttp.parseQueryInstant(query, "beforeAt");
            String beforeId = UiHttp.parseQueryParam(query, "beforeId");
            VardeAdmin.OutcomeCursor before = beforeAt == null
                ? null
                : new VardeAdmin.OutcomeCursor(beforeAt, beforeId == null ? Long.MAX_VALUE : Long.parseLong(beforeId));
            Instant now = Instant.now();
            Instant rawFrom = UiHttp.parseQueryInstant(query, "from");
            Instant rawTo = UiHttp.parseQueryInstant(query, "to");
            Instant anchor = now;
            if (rawTo != null && rawTo.isBefore(anchor)) {
                anchor = rawTo;
            }
            if (beforeAt != null && beforeAt.isBefore(anchor)) {
                anchor = beforeAt;
            }
            Instant from = rawFrom != null ? rawFrom : anchor.minus(DEFAULT_OUTCOMES_WINDOW);
            Instant to = rawTo != null ? rawTo : OPEN_END;
            UiHttp.sendJson(ex, 200, UiJson.outcomes(varde.admin().outcomes(topic, from, to, outcome, before, limit)));
            return true;
        }
        String countsTopic = UiHttp.extractMiddle(path, "/api/topics/", "/outcome-counts");
        if (countsTopic != null) {
            String query = ex.getRequestURI().getRawQuery();
            Instant now = Instant.now();
            Instant rawFrom = UiHttp.parseQueryInstant(query, "from");
            Instant rawTo = UiHttp.parseQueryInstant(query, "to");
            Instant anchor = rawTo != null && rawTo.isBefore(now) ? rawTo : now;
            Instant from = rawFrom != null ? rawFrom : anchor.minus(DEFAULT_COUNTS_WINDOW);
            Instant to = rawTo != null ? rawTo : OPEN_END;
            UiHttp.sendJson(ex, 200, UiJson.outcomeCounts(
                varde.admin().outcomeCounts(UiHttp.decodePathSegment(countsTopic), from, to)));
            return true;
        }
        String tasksTopic = UiHttp.extractMiddle(path, "/api/topics/", "/tasks");
        if (tasksTopic != null) {
            String topic = UiHttp.decodePathSegment(tasksTopic);
            String query = ex.getRequestURI().getRawQuery();
            String stateParam = UiHttp.parseQueryParam(query, "state");
            VardeAdmin.QueueState state = stateParam == null || stateParam.isBlank()
                ? null
                : VardeAdmin.QueueState.valueOf(stateParam.toUpperCase(Locale.ROOT));
            String afterParam = UiHttp.parseQueryParam(query, "after");
            long after = afterParam == null || afterParam.isBlank() ? 0L : Long.parseLong(afterParam);
            int limit = UiHttp.parseQueryInt(query, "limit", 50);
            UiHttp.sendJson(ex, 200, UiJson.queuedTasks(varde.admin().queuedTasks(topic, state, after, limit)));
            return true;
        }
        return false;
    }

    private VardeAdmin adminFor(HttpExchange ex) {
        String actor = actorResolver.apply(ex);
        return actor != null ? varde.admin().withActor(actor) : varde.admin();
    }

    private boolean handlePost(HttpExchange ex, String path) throws IOException {
        VardeAdmin admin = adminFor(ex);
        // Bulk dead-letter actions: one bounded batch per request (limit <= 500); the dashboard repeats
        // the request until it returns 0
        String bulkReviveTopic = UiHttp.extractMiddle(path, "/api/topics/", "/dead-letters/revive");
        String bulkDiscardTopic = UiHttp.extractMiddle(path, "/api/topics/", "/dead-letters/discard");
        String bulkTopic = bulkReviveTopic != null ? bulkReviveTopic : bulkDiscardTopic;
        if (bulkTopic != null) {
            boolean revive = bulkReviveTopic != null;
            String topic = UiHttp.decodePathSegment(bulkTopic);
            String query = ex.getRequestURI().getRawQuery();
            String ident = UiHttp.parseQueryParam(query, "identifier");
            VardeAdmin.Selector selector = VardeAdmin.Selector.builder(topic)
                .identifier(ident == null || ident.isBlank() ? null : ident)
                .limit(UiHttp.parseQueryInt(query, "limit", 500))
                .build();
            int n = revive
                ? admin.reviveDeadLetters(selector)
                : admin.discardDeadLetters(selector);
            UiHttp.sendJson(ex, 200, "{\"" + (revive ? "revived" : "discarded") + "\":" + n + "}");
            return true;
        }
        String reviveIdStr = UiHttp.extractMiddle(path, "/api/dead-letters/", "/revive");
        if (reviveIdStr != null) {
            int revived = admin.reviveDeadLetters(Long.parseLong(reviveIdStr));
            UiHttp.sendJson(ex, 200, "{\"revived\":" + revived + "}");
            return true;
        }
        String discardIdStr = UiHttp.extractMiddle(path, "/api/dead-letters/", "/discard");
        if (discardIdStr != null) {
            int discarded = admin.discardDeadLetters(Long.parseLong(discardIdStr));
            UiHttp.sendJson(ex, 200, "{\"discarded\":" + discarded + "}");
            return true;
        }
        String replayIdStr = UiHttp.extractMiddle(path, "/api/outcomes/", "/replay");
        if (replayIdStr != null) {
            long id = Long.parseLong(replayIdStr);
            String completedAtStr = UiHttp.parseQueryParam(ex.getRequestURI().getRawQuery(), "completedAt");
            if (completedAtStr == null) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"missing completedAt\"}");
                return true;
            }
            Optional<Long> newId = admin.replay(id, Instant.parse(completedAtStr));
            UiHttp.sendJson(ex, newId.isPresent() ? 200 : 404,
                newId.map(v -> "{\"replayedTaskId\":" + v + "}").orElse("{\"error\":\"not_found\"}"));
            return true;
        }
        String cancelIdStr = UiHttp.extractMiddle(path, "/api/tasks/", "/cancel");
        if (cancelIdStr != null) {
            int cancelled = admin.cancel(Long.parseLong(cancelIdStr));
            UiHttp.sendJson(ex, 200, "{\"cancelled\":" + cancelled + "}");
            return true;
        }
        String runNowIdStr = UiHttp.extractMiddle(path, "/api/tasks/", "/run-now");
        if (runNowIdStr != null) {
            int promoted = admin.runNow(Long.parseLong(runNowIdStr));
            UiHttp.sendJson(ex, 200, "{\"promoted\":" + promoted + "}");
            return true;
        }
        String pauseTopic = UiHttp.extractMiddle(path, "/api/topics/", "/pause");
        if (pauseTopic != null) {
            boolean paused = admin.pause(UiHttp.decodePathSegment(pauseTopic));
            UiHttp.sendJson(ex, 200, "{\"paused\":" + paused + "}");
            return true;
        }
        String deleteTopic = UiHttp.extractMiddle(path, "/api/topics/", "/delete");
        if (deleteTopic != null) {
            try {
                Optional<VardeAdmin.DeletedTopic> deleted = admin.deleteTopic(UiHttp.decodePathSegment(deleteTopic));
                UiHttp.sendJson(ex, deleted.isPresent() ? 200 : 404, deleted
                    .map(d -> "{\"deleted\":true,\"deadLetters\":" + d.deadLetters() + ",\"outcomes\":" + d.outcomes() + "}")
                    .orElse("{\"error\":\"not_found\"}"));
            } catch (VardeAdmin.TopicInUseException e) {
                UiHttp.sendJson(ex, 409, "{\"error\":" + UiJson.quote(Objects.requireNonNullElse(e.getMessage(), "topic_in_use")) + "}");
            }
            return true;
        }
        String resumeTopic = UiHttp.extractMiddle(path, "/api/topics/", "/resume");
        if (resumeTopic != null) {
            boolean resumed = admin.resume(UiHttp.decodePathSegment(resumeTopic));
            UiHttp.sendJson(ex, 200, "{\"resumed\":" + resumed + "}");
            return true;
        }
        if (path.startsWith("/api/families/") && (path.endsWith("/activate") || path.endsWith("/deactivate"))) {
            boolean activate = path.endsWith("/activate");
            String suffix = activate ? "/activate" : "/deactivate";
            String familyKeySegment = path.substring("/api/families/".length(), path.length() - suffix.length());
            int sep = familyKeySegment.indexOf("/keys/");
            if (sep <= 0 || sep + 6 >= familyKeySegment.length()) {
                return false;
            }
            String rawFamily = familyKeySegment.substring(0, sep);
            String rawKey = familyKeySegment.substring(sep + 6);
            if (rawFamily.indexOf('/') >= 0 || rawKey.indexOf('/') >= 0) {
                return false;
            }
            String family = UiHttp.decodePathSegment(rawFamily);
            String key = UiHttp.decodePathSegment(rawKey);
            if (family.isBlank() || key.isBlank()) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"bad_request\"}");
                return true;
            }
            boolean changed = toggleFamilyKey(family, key, activate);
            UiHttp.sendJson(ex, 200, "{\"" + (activate ? "activated" : "deactivated") + "\":" + changed + "}");
            return true;
        }
        String rescheduleIdStr = UiHttp.extractMiddle(path, "/api/tasks/", "/reschedule");
        if (rescheduleIdStr != null) {
            long id = parseId(rescheduleIdStr);
            Instant runAt = UiHttp.parseQueryInstant(ex.getRequestURI().getRawQuery(), "runAt");
            if (runAt == null) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"missing runAt\"}");
                return true;
            }
            int updated = admin.reschedule(runAt, id);
            UiHttp.sendJson(ex, 200, "{\"rescheduled\":" + updated + "}");
            return true;
        }
        String reprioritizeIdStr = UiHttp.extractMiddle(path, "/api/tasks/", "/reprioritize");
        if (reprioritizeIdStr != null) {
            long id = parseId(reprioritizeIdStr);
            String pStr = UiHttp.parseQueryParam(ex.getRequestURI().getRawQuery(), "priority");
            if (pStr == null || pStr.isBlank()) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"missing priority\"}");
                return true;
            }
            int updated = admin.reprioritize(Integer.parseInt(pStr), id);
            UiHttp.sendJson(ex, 200, "{\"reprioritized\":" + updated + "}");
            return true;
        }
        String rateLimitClearTopic = UiHttp.extractMiddle(path, "/api/topics/", "/rate-limit/clear");
        if (rateLimitClearTopic != null) {
            boolean cleared = admin.clearRateLimit(UiHttp.decodePathSegment(rateLimitClearTopic));
            UiHttp.sendJson(ex, 200, "{\"cleared\":" + cleared + "}");
            return true;
        }
        String rateLimitTopic = UiHttp.extractMiddle(path, "/api/topics/", "/rate-limit");
        if (rateLimitTopic != null) {
            String query = ex.getRequestURI().getRawQuery();
            String permitsStr = UiHttp.parseQueryParam(query, "permits");
            String perMsStr = UiHttp.parseQueryParam(query, "perMs");
            String burstStr = UiHttp.parseQueryParam(query, "burst");
            if (permitsStr == null || perMsStr == null) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"missing permits or perMs\"}");
                return true;
            }
            int permits = Integer.parseInt(permitsStr);
            long perMs = Long.parseLong(perMsStr);
            int burst = burstStr != null && !burstStr.isBlank() ? Integer.parseInt(burstStr) : permits;
            VardeAdmin.RateLimitOverride saved = admin.setRateLimit(
                UiHttp.decodePathSegment(rateLimitTopic), permits, Duration.ofMillis(perMs), burst);
            UiHttp.sendJson(ex, 200, UiJson.rateLimit(saved));
            return true;
        }
        String bulkCancelTopic = UiHttp.extractMiddle(path, "/api/topics/", "/tasks/cancel");
        if (bulkCancelTopic != null) {
            VardeAdmin.Selector sel = buildSelectorFromQuery(
                UiHttp.decodePathSegment(bulkCancelTopic), ex.getRequestURI().getRawQuery(), 500);
            UiHttp.sendJson(ex, 200, "{\"cancelled\":" + admin.cancel(sel) + "}");
            return true;
        }
        String bulkRunNowTopic = UiHttp.extractMiddle(path, "/api/topics/", "/tasks/run-now");
        if (bulkRunNowTopic != null) {
            VardeAdmin.Selector sel = buildSelectorFromQuery(
                UiHttp.decodePathSegment(bulkRunNowTopic), ex.getRequestURI().getRawQuery(), 500);
            UiHttp.sendJson(ex, 200, "{\"promoted\":" + admin.runNow(sel) + "}");
            return true;
        }
        String bulkReplayTopic = UiHttp.extractMiddle(path, "/api/topics/", "/outcomes/replay");
        if (bulkReplayTopic != null) {
            VardeAdmin.Selector sel = buildSelectorFromQuery(
                UiHttp.decodePathSegment(bulkReplayTopic), ex.getRequestURI().getRawQuery(), 500);
            VardeAdmin.ReplayResult res = admin.replay(sel);
            UiHttp.sendJson(ex, 200, "{\"replayed\":" + res.replayed() + ",\"lastTaskId\":" + res.lastTaskId() + "}");
            return true;
        }
        String pauseFeed = UiHttp.extractMiddle(path, "/api/feeds/", "/pause");
        if (pauseFeed != null) {
            boolean ok = UiQueries.setFeedPaused(dataSource, UiHttp.decodePathSegment(pauseFeed), true);
            UiHttp.sendJson(ex, 200, "{\"paused\":" + ok + "}");
            return true;
        }
        String resumeFeed = UiHttp.extractMiddle(path, "/api/feeds/", "/resume");
        if (resumeFeed != null) {
            boolean ok = UiQueries.setFeedPaused(dataSource, UiHttp.decodePathSegment(resumeFeed), false);
            UiHttp.sendJson(ex, 200, "{\"resumed\":" + ok + "}");
            return true;
        }
        if (path.startsWith("/api/feeds/") && (path.endsWith("/pause") || path.endsWith("/resume"))) {
            boolean pause = path.endsWith("/pause");
            String inner = path.substring("/api/feeds/".length(), path.length() - (pause ? "/pause".length() : "/resume".length()));
            int marker = inner.indexOf("/partitions/");
            if (marker > 0) {
                String feedName = UiHttp.decodePathSegment(inner.substring(0, marker));
                String partName = UiHttp.decodePathSegment(inner.substring(marker + "/partitions/".length()));
                boolean ok = UiQueries.setFeedPartitionPaused(dataSource, feedName, partName, pause);
                UiHttp.sendJson(ex, 200, "{\"" + (pause ? "paused" : "resumed") + "\":" + ok + "}");
                return true;
            }
        }
        String pauseSchedule = UiHttp.extractMiddle(path, "/api/schedules/", "/pause");
        if (pauseSchedule != null) {
            boolean ok = UiQueries.setSchedulePaused(dataSource, UiHttp.decodePathSegment(pauseSchedule), true);
            UiHttp.sendJson(ex, 200, "{\"paused\":" + ok + "}");
            return true;
        }
        String resumeSchedule = UiHttp.extractMiddle(path, "/api/schedules/", "/resume");
        if (resumeSchedule != null) {
            boolean ok = UiQueries.setSchedulePaused(dataSource, UiHttp.decodePathSegment(resumeSchedule), false);
            UiHttp.sendJson(ex, 200, "{\"resumed\":" + ok + "}");
            return true;
        }
        return false;
    }

    private boolean toggleFamilyKey(String family, String key, boolean activate) {
        if (varde instanceof VardeEngine engine) {
            boolean changed = activate
                ? engine.activateFamilyKey(family, key)
                : engine.deactivateFamilyKey(family, key);
            if (changed) {
                engine.dispatchFamilyChange(
                    activate ? TopicFamilySync.Action.ACTIVATE : TopicFamilySync.Action.DEACTIVATE,
                    family,
                    key
                );
            }
            return changed;
        }
        try (Connection conn = dataSource.getConnection()) {
            return activate
                ? TopicFamilySync.activate(conn, family, key)
                : TopicFamilySync.deactivate(conn, family, key);
        } catch (SQLException e) {
            throw new VardeException("Failed to toggle topic family key", e);
        }
    }

    private List<UiJson.FamilyRow> listFamilies() {
        String sql = """
            SELECT family_name, key_value, active, updated_at
            FROM varde.topic_family_key
            ORDER BY family_name ASC, key_value ASC
            """;
        Map<String, List<UiJson.FamilyKeyRow>> byFamily = new LinkedHashMap<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(UI_QUERY_TIMEOUT_SECONDS);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String familyName = rs.getString(1);
                    UiJson.FamilyKeyRow keyRow = new UiJson.FamilyKeyRow(
                        rs.getString(2),
                        rs.getBoolean(3),
                        rs.getTimestamp(4).toInstant()
                    );
                    byFamily.computeIfAbsent(familyName, _ -> new ArrayList<>()).add(keyRow);
                }
            }
            List<UiJson.FamilyRow> rows = new ArrayList<>(byFamily.size());
            byFamily.forEach((name, keys) -> rows.add(new UiJson.FamilyRow(name, List.copyOf(keys))));
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list topic families", e);
        }
    }

    private static long parseId(String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid numeric id: " + raw, e);
        }
    }

    private static VardeAdmin.Selector buildSelectorFromQuery(String topic, @Nullable String query, int defaultLimit) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
            .limit(UiHttp.parseQueryInt(query, "limit", defaultLimit));
        String ident = UiHttp.parseQueryParam(query, "identifier");
        if (ident != null && !ident.isBlank()) {
            b.identifier(ident);
        }
        String state = UiHttp.parseQueryParam(query, "state");
        if (state != null && !state.isBlank()) {
            b.state(VardeAdmin.QueueState.valueOf(state.toUpperCase(Locale.ROOT)));
        }
        String outcome = UiHttp.parseQueryParam(query, "outcome");
        if (outcome != null && !outcome.isBlank()) {
            b.outcome(VardeAdmin.Outcome.valueOf(outcome.toUpperCase(Locale.ROOT)));
        }
        String err = UiHttp.parseQueryParam(query, "errorContains");
        if (err != null && !err.isBlank()) {
            b.errorContains(err);
        }
        Instant from = UiHttp.parseQueryInstant(query, "from");
        Instant to = UiHttp.parseQueryInstant(query, "to");
        if (from != null || to != null) {
            b.completedBetween(from, to);
        }
        String after = UiHttp.parseQueryParam(query, "afterTaskId");
        if (after != null && !after.isBlank()) {
            b.afterTaskId(Long.parseLong(after));
        }
        return b.build();
    }

    /** Single-flight coalescing so concurrent browser tabs share one topic-summary DB query with zero staleness. */
    private List<UiJson.TopicRow> listTopicSummariesCoalesced() {
        while (true) {
            CompletableFuture<List<UiJson.TopicRow>> existing = topicsInFlight.get();
            if (existing != null) {
                try {
                    return existing.join();
                } catch (CompletionException e) {
                    if (e.getCause() instanceof RuntimeException re) {
                        throw re;
                    }
                    if (e.getCause() instanceof Error err) {
                        throw err;
                    }
                    throw new VardeException("Failed to list topics", e.getCause());
                }
            }
            CompletableFuture<List<UiJson.TopicRow>> created = new CompletableFuture<>();
            if (topicsInFlight.compareAndSet(null, created)) {
                try {
                    List<UiJson.TopicRow> rows = listTopicSummaries();
                    created.complete(rows);
                    return rows;
                } catch (Throwable t) {
                    created.completeExceptionally(t);
                    throw t;
                } finally {
                    topicsInFlight.compareAndSet(created, null);
                }
            }
        }
    }

    /** Metadata-only dead-letter query for the UI (skips detoasting/transferring bytea payloads and jsonb headers). */
    private List<UiJson.DeadLetterRow> listDeadLetterSummaries(String topic, int limit) {
        String sql = """
            SELECT d.task_id, d.identifier, d.failures, d.dead_at, d.last_error
            FROM varde.dead_letter d
            JOIN varde.topic t ON t.id = d.topic_id
            WHERE t.name = ?
            ORDER BY d.dead_at DESC
            LIMIT ?
            """;
        List<UiJson.DeadLetterRow> rows = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(UI_QUERY_TIMEOUT_SECONDS);
            ps.setString(1, topic);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(new UiJson.DeadLetterRow(
                        rs.getLong(1),
                        rs.getString(2),
                        rs.getInt(3),
                        rs.getTimestamp(4).toInstant(),
                        rs.getString(5)
                    ));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list dead letters", e);
        }
    }

    /** Single aggregate SQL query on one connection — zero N+1 or nested pool checkouts. */
    private List<UiJson.TopicRow> listTopicSummaries() {
        List<UiJson.TopicRow> rows = new ArrayList<>();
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
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(UI_QUERY_TIMEOUT_SECONDS);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String ordering = rs.getShort(2) == 1 ? "SINGULAR" : "FIFO";
                    rows.add(new UiJson.TopicRow(
                        name,
                        ordering,
                        rs.getLong(3),
                        rs.getLong(4),
                        rs.getLong(5),
                        rs.getLong(6),
                        rs.getBoolean(7)
                    ));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new VardeException("Failed to list topics", e);
        }
    }

    public static final class Builder {
        private final Varde varde;
        private final DataSource dataSource;
        private @Nullable FlowsUiEndpoint flowsEndpoint;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable Predicate<HttpExchange> authorizer;
        private Function<HttpExchange, @Nullable String> actorResolver =
            ex -> ex.getPrincipal() != null ? ex.getPrincipal().getUsername() : null;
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

        /**
         * Extracts the actor identity passed to
         * {@link io.github.khopland.varde.VardeAdmin#withActor(String)} on mutating
         * {@code POST /api/*} requests. Defaults to {@code HttpExchange.getPrincipal().getUsername()}.
         */
        public Builder actorResolver(Function<HttpExchange, @Nullable String> actorResolver) {
            this.actorResolver = Objects.requireNonNull(actorResolver, "actorResolver");
            return this;
        }

        /** Mounts {@code /api/flows/*} workflow inspection and admin endpoints backed by {@code flows}. */
        public Builder flows(io.github.khopland.varde.flow.VardeFlows flows) {
            Objects.requireNonNull(flows, "flows");
            this.flowsEndpoint = new FlowsUiHandler(flows);
            return this;
        }

        public VardeUiServer build() {
            return new VardeUiServer(this);
        }
    }
}
