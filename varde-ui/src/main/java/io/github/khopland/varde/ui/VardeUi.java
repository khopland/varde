package io.github.khopland.varde.ui;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.sql.DataSource;

import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Transport-agnostic dashboard engine hosting Varde's admin API and static web UI.
 *
 * <p>Mount this inside any HTTP server (Spring MVC, Jakarta Servlet, Ktor, Javalin, Quarkus, or the standalone
 * {@link VardeUiServer}) by translating incoming requests into {@link UiRequest} with a {@link UiUser} resolved by
 * whatever authentication package the application already uses.
 *
 * <p>Enforces:
 * <ul>
 *   <li>Authorization via {@link UiRequest#user()}: {@code null} is refused on {@code /api/*}, and {@code POST}
 *       requires {@link UiUser#mayChange()} and a non-blank {@value #CSRF_HEADER} header.</li>
 *   <li>Bounded concurrency ({@link Builder#maxConcurrentRequests}) and per-request deadlines
 *       ({@link Builder#requestTimeout}).</li>
 *   <li>Strict security headers ({@link #SECURITY_HEADERS}) and audit logging to
 *       {@code io.github.khopland.varde.ui.changes}.</li>
 * </ul>
 */
public final class VardeUi implements AutoCloseable {

    /** Header required on every {@code POST} to {@code /api/*}. */
    public static final String CSRF_HEADER = "X-Varde-Csrf";
    /** Maximum accepted body size in bytes for {@code POST} requests. */
    public static final int MAX_REQUEST_BODY_BYTES = 64 * 1024;
    /** Security headers every adapter should include on responses from {@link #handle(UiRequest)}. */
    public static final Map<String, String> SECURITY_HEADERS = Map.of(
        "X-Content-Type-Options", "nosniff",
        "X-Frame-Options", "DENY",
        "Referrer-Policy", "no-referrer",
        "Content-Security-Policy", UiHttp.CSP_HEADER
    );

    private static final Logger log = LoggerFactory.getLogger(VardeUi.class);
    /** Who changed what, one line for each change. */
    private static final Logger changes = LoggerFactory.getLogger("io.github.khopland.varde.ui.changes");
    private static final String STATIC_PREFIX = "/io/github/khopland/varde/ui/static";
    private static final Pattern SAFE_BASE_PATH = Pattern.compile("/[a-zA-Z0-9._~/-]+");

    private final List<UiEndpoint> endpoints;
    private final String basePath;
    private final Duration requestTimeout;
    private final Semaphore inFlightRequests;
    private final byte @Nullable [] indexHtml;
    private final ConcurrentHashMap<String, byte[]> staticCache = new ConcurrentHashMap<>();
    private volatile @Nullable ScheduledThreadPoolExecutor deadlines;

    @FunctionalInterface
    interface BodyReader {
        @Nullable String read() throws IOException;
    }

    /** Interrupts the thread it is made on if the request it handles runs out of time before {@link #finish}. */
    private static final class Deadline {
        private final Thread handler = Thread.currentThread();
        private boolean finished;
        private boolean expired;

        synchronized void expire() {
            if (!finished) {
                expired = true;
                handler.interrupt();
            }
        }

        /** Called on the handler's thread, which is not interrupted from then on; whether time had run out. */
        synchronized boolean finish() {
            if (!finished) {
                finished = true;
                if (expired) {
                    Thread.interrupted();
                }
            }
            return expired;
        }
    }

    private VardeUi(Builder b) {
        UiEndpoint workflowsEndpoint = b.workflows == null ? null
            : new FlowsUiHandler(b.workflows, b.reproRedactor, b.allowUnredactedRepro);
        UiEndpoint tasks = new TasksUiHandler(b.varde, SqlSchema.of(b.varde.schema()).wrap(b.dataSource),
            workflowsEndpoint != null, b.feeds != null, b.reproRedactor, b.allowUnredactedRepro);
        this.endpoints = Stream.of(workflowsEndpoint, b.feeds, tasks).filter(Objects::nonNull).toList();
        this.basePath = b.basePath;
        this.requestTimeout = b.requestTimeout;
        this.inFlightRequests = new Semaphore(b.maxConcurrentRequests);
        byte[] rawIndex = UiHttp.loadResourceOrNull(STATIC_PREFIX + "/index.html");
        this.indexHtml = rawIndex == null ? null : rewriteIndexHtml(rawIndex, b.basePath);
    }

    private ScheduledThreadPoolExecutor deadlines() {
        ScheduledThreadPoolExecutor timer = this.deadlines;
        if (timer != null) {
            return timer;
        }
        synchronized (this) {
            timer = this.deadlines;
            if (timer == null) {
                timer = new ScheduledThreadPoolExecutor(1,
                    Thread.ofPlatform().daemon().name("varde-ui-deadlines").factory());
                timer.setRemoveOnCancelPolicy(true);
                this.deadlines = timer;
            }
            return timer;
        }
    }

    public static Builder builder(Varde varde, DataSource dataSource) {
        return new Builder(varde, dataSource);
    }

    /** Normalized mount path: {@code ""} when mounted at root, or {@code "/varde"} (leading slash, no trailing slash). */
    public String basePath() {
        return basePath;
    }

    /** Handles a single dashboard or API request. */
    public UiResponse handle(UiRequest request) {
        Objects.requireNonNull(request, "request");
        return handle(request.method(), request.path(), request.query(), request.csrfPresent(),
            request::user, request::body);
    }

    /** Handles a request while bounding user resolution and body reading under the same request deadline. */
    UiResponse handle(
        String method,
        String rawPath,
        @Nullable String query,
        boolean csrfPresent,
        Supplier<@Nullable UiUser> userSupplier,
        BodyReader bodyReader
    ) {
        Deadline deadline = new Deadline();
        Future<?> alarm = null;
        try {
            alarm = deadlines().schedule(deadline::expire, requestTimeout.toNanos(), TimeUnit.NANOSECONDS);
            return dispatch(method, rawPath, query, csrfPresent, userSupplier, bodyReader);
        } catch (IllegalArgumentException | DateTimeParseException e) {
            return fail(deadline, 400, "bad_request");
        } catch (InterruptedException e) {
            return fail(deadline, 503, "service_unavailable");
        } catch (RejectedExecutionException e) {
            return fail(deadline, 503, "service_unavailable");
        } catch (RuntimeException | IOException e) {
            // Never echo raw SQL or internal error details to HTTP callers
            log.warn("Varde UI request failed: {}", e.getMessage());
            return fail(deadline, 500, "internal_error");
        } finally {
            deadline.finish();
            if (alarm != null) {
                alarm.cancel(false);
            }
        }
    }

    @Override
    public synchronized void close() {
        ScheduledThreadPoolExecutor timer = this.deadlines;
        this.deadlines = null;
        if (timer != null) {
            timer.shutdownNow();
        }
    }

    private static UiResponse fail(Deadline deadline, int status, String error) {
        boolean timedOut = deadline.finish();
        return UiResponse.json(timedOut ? 503 : status, "{\"error\":\"" + (timedOut ? "timeout" : error) + "\"}");
    }

    private UiResponse dispatch(
        String method,
        String rawPath,
        @Nullable String query,
        boolean csrfPresent,
        Supplier<@Nullable UiUser> userSupplier,
        BodyReader bodyReader
    ) throws InterruptedException, IOException {
        String path = stripBasePath(rawPath);

        if (!path.startsWith("/api/")) {
            if ("GET".equals(method)) {
                UiResponse staticResponse = serveStatic(path);
                if (staticResponse != null) {
                    return staticResponse;
                }
            }
            return UiResponse.json(404, "{\"error\":\"not_found\"}");
        }

        boolean post = "POST".equals(method);
        if (post && !csrfPresent) {
            return UiResponse.json(403, "{\"error\":\"missing_csrf_header\"}");
        }
        UiUser user = userSupplier.get();
        if (user == null || (post && !user.mayChange())) {
            return UiResponse.json(403, "{\"error\":\"forbidden\"}");
        }
        // Bound concurrent API requests so dashboard refreshes can never starve the DB pool
        if (!inFlightRequests.tryAcquire(2, TimeUnit.SECONDS)) {
            return UiResponse.json(503, "{\"error\":\"too_many_requests\"}");
        }
        try {
            String body = post ? bodyReader.read() : null;
            if (body != null && body.getBytes(StandardCharsets.UTF_8).length > MAX_REQUEST_BODY_BYTES) {
                return UiResponse.json(413, "{\"error\":\"body_too_large\"}");
            }
            String normalizedBody = body != null && body.isEmpty() ? null : body;
            UiAnswer answer = answer(method, UiCall.of(user, path, query, normalizedBody));
            return UiResponse.json(answer.status(), answer.json());
        } finally {
            inFlightRequests.release();
        }
    }

    private String stripBasePath(String rawPath) {
        String path = rawPath;
        if (!basePath.isEmpty()) {
            if (path.equals(basePath)) {
                path = "/";
            } else if (path.startsWith(basePath + "/")) {
                path = path.substring(basePath.length());
            }
        }
        return path.isEmpty() ? "/" : path;
    }

    private UiAnswer answer(String method, UiCall call) {
        boolean post = "POST".equals(method);
        if (!post && !"GET".equals(method)) {
            return UiAnswer.NOT_FOUND;
        }
        for (UiEndpoint endpoint : endpoints) {
            UiAnswer answer = post ? change(endpoint, call) : endpoint.get(call);
            if (answer != null) {
                return answer;
            }
        }
        return UiAnswer.NOT_FOUND;
    }

    private static @Nullable UiAnswer change(UiEndpoint endpoint, UiCall call) {
        String asked = call.query() == null ? call.path() : call.path() + "?" + call.query();
        try {
            UiAnswer answer = endpoint.post(call);
            if (answer != null) {
                changes.info("{} did {}: {} {}", call.user().name(), asked, answer.status(), answer.json());
            }
            return answer;
        } catch (RuntimeException e) {
            // One that timed out may have taken effect
            changes.info("{} tried {}: {}", call.user().name(), asked, e.toString());
            throw e;
        }
    }

    private @Nullable UiResponse serveStatic(String path) {
        if (indexHtml == null) {
            return null;
        }
        if ("/".equals(path) || "/index.html".equals(path)) {
            return new UiResponse(200, "text/html; charset=utf-8", indexHtml, "no-cache");
        }
        if (path.contains("..") || path.contains("\\")) {
            return null;
        }
        byte[] asset = loadStaticAsset(path);
        if (asset != null) {
            String cache = path.startsWith("/assets/") ? "public, max-age=31536000, immutable" : "no-cache";
            return new UiResponse(200, UiHttp.contentTypeForPath(path), asset, cache);
        }
        // Client-side SPA routes (no file extension) fall back to index.html
        int lastSlash = path.lastIndexOf('/');
        String lastSeg = lastSlash >= 0 ? path.substring(lastSlash + 1) : path;
        if (!lastSeg.contains(".")) {
            return new UiResponse(200, "text/html; charset=utf-8", indexHtml, "no-cache");
        }
        return null;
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

    /** Rewrites root-relative asset URLs and injects {@code varde-base-path} metadata when mounted under a sub-path. */
    static byte[] rewriteIndexHtml(byte[] raw, String basePath) {
        if (basePath.isEmpty()) {
            return raw;
        }
        String html = new String(raw, StandardCharsets.UTF_8);
        html = html.replace("src=\"/assets/", "src=\"" + basePath + "/assets/")
            .replace("href=\"/assets/", "href=\"" + basePath + "/assets/");
        String meta = "<meta name=\"varde-base-path\" content=\"" + basePath + "\" />";
        int headClose = html.indexOf("</head>");
        if (headClose >= 0) {
            html = html.substring(0, headClose) + "    " + meta + "\n  " + html.substring(headClose);
        }
        return html.getBytes(StandardCharsets.UTF_8);
    }

    /** Normalizes a mount path to {@code ""} (root) or {@code "/segment/..."} (leading slash, no trailing slash). */
    public static String normalizeBasePath(String path) {
        String trimmed = Objects.requireNonNull(path, "basePath").strip();
        if (trimmed.isEmpty() || "/".equals(trimmed)) {
            return "";
        }
        String normalized = trimmed.startsWith("/") ? trimmed : "/" + trimmed;
        while (normalized.endsWith("/") && normalized.length() > 1) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        if ("/".equals(normalized)) {
            return "";
        }
        if (!SAFE_BASE_PATH.matcher(normalized).matches() || normalized.contains("..") || normalized.contains("//")) {
            throw new IllegalArgumentException("Invalid basePath: '" + path + "'");
        }
        return normalized;
    }

    public static final class Builder {
        private final Varde varde;
        private final DataSource dataSource;
        private io.github.khopland.varde.workflow.@Nullable VardeWorkflows workflows;
        private @Nullable UiEndpoint feeds;
        private String basePath = "";
        private int maxConcurrentRequests = 8;
        private Duration requestTimeout = Duration.ofSeconds(30);
        private ReproRedactor reproRedactor = ReproRedactor.defaults();
        private boolean allowUnredactedRepro;

        private Builder(Varde varde, DataSource dataSource) {
            this.varde = Objects.requireNonNull(varde, "varde");
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        /** Mount path when embedded inside an application server (for example {@code /varde}); empty or {@code /} for root. */
        public Builder basePath(String basePath) {
            this.basePath = normalizeBasePath(basePath);
            return this;
        }

        /**
         * The longest a request may take, 30 seconds by default, until it is given up with HTTP 503 and its
         * database connection is let go. An action given up on may still have taken effect.
         */
        public Builder requestTimeout(Duration requestTimeout) {
            if (!Objects.requireNonNull(requestTimeout, "requestTimeout").isPositive()) {
                throw new IllegalArgumentException("requestTimeout must be positive");
            }
            this.requestTimeout = requestTimeout;
            return this;
        }

        public Builder maxConcurrentRequests(int maxConcurrentRequests) {
            if (maxConcurrentRequests < 1) {
                throw new IllegalArgumentException("maxConcurrentRequests must be >= 1");
            }
            this.maxConcurrentRequests = maxConcurrentRequests;
            return this;
        }

        /** Shows the runs of {@code workflows} and lets operators change them. Without this the dashboard has no workflows. */
        public Builder workflows(io.github.khopland.varde.workflow.VardeWorkflows workflows) {
            this.workflows = Objects.requireNonNull(workflows, "workflows");
            return this;
        }

        /** Sets the PII/secret redactor used by {@code /repro} export endpoints (defaults to {@link ReproRedactor#defaults()}). */
        public Builder reproRedactor(ReproRedactor redactor) {
            this.reproRedactor = Objects.requireNonNull(redactor, "redactor");
            return this;
        }

        /** Allows callers with {@link UiUser#seesPayloads()} to request {@code ?redact=none} on {@code /repro} exports. */
        public Builder allowUnredactedRepro(boolean allow) {
            this.allowUnredactedRepro = allow;
            return this;
        }

        /** Mounts {@code /api/feeds/*} live feed admin endpoints backed by {@code feeds}. */
        public Builder feeds(io.github.khopland.varde.feed.VardeFeeds feeds) {
            Objects.requireNonNull(feeds, "feeds");
            this.feeds = new FeedsUiHandler(feeds);
            return this;
        }

        public VardeUi build() {
            return new VardeUi(this);
        }
    }
}
