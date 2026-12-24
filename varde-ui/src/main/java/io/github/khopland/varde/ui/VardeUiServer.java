package io.github.khopland.varde.ui;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.SqlSchema;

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
 *   <li>Refuses to start on non-loopback interfaces unless told who its {@linkplain Builder#users users} are.</li>
 *   <li>Refuses every read and write of {@code /api/*} that is not from one of them.</li>
 *   <li>On loopback without users, permits read-only {@code GET /api/*} (with Host/Origin checks) and refuses every
 *       {@code POST}.</li>
 *   <li>Refuses to start on every interface ({@code 0.0.0.0}, {@code ::}) without
 *       {@linkplain Builder#allowedHosts allowed hosts}.</li>
 *   <li>Validates {@code Host} and {@code Origin} headers (blocking DNS rebinding and cross-site requests)
 *       and requires a non-blank {@code X-Varde-Csrf} header on every {@code POST}.</li>
 *   <li>Serves strict CSP ({@code script-src 'self'}) with external JS assets and zero inline JS.</li>
 *   <li>Bounds concurrent API requests with a semaphore and aggregates topic stats in a single SQL query.</li>
 *   <li>Bounds each request: its time, its queries' time, the rows they return and the body it may carry.</li>
 * </ul>
 */
public final class VardeUiServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(VardeUiServer.class);
    /** Who changed what, one line for each change. */
    private static final Logger changes = LoggerFactory.getLogger("io.github.khopland.varde.ui.changes");
    private static final String STATIC_PREFIX = "/io/github/khopland/varde/ui/static";
    private static final String CSRF_HEADER = "X-Varde-Csrf";
    private static final int MAX_REQUEST_BODY_BYTES = 64 * 1024;
    /** Who asks when nobody has to say who they are, which is only so on loopback. */
    private static final UiUser ANYONE = new UiUser("anyone", false, true);
    static final Duration ADMIN_QUERY_TIMEOUT = Duration.ofSeconds(10);

    private final List<UiEndpoint> endpoints;
    private final String host;
    private final boolean configuredIsLoopback;
    private final List<String> allowedHosts;
    private final UiHosts hosts;
    private final Duration requestTimeout;
    private final int configuredPort;
    private final @Nullable Function<HttpExchange, @Nullable UiUser> users;
    private final Semaphore inFlightRequests;
    private final byte @Nullable [] indexHtml;
    private final ConcurrentHashMap<String, byte[]> staticCache = new ConcurrentHashMap<>();

    private volatile @Nullable HttpServer server;
    private volatile @Nullable ExecutorService executor;
    private volatile @Nullable ScheduledExecutorService deadlines;
    private volatile int boundPort;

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

    private VardeUiServer(Builder b) {
        UiEndpoint tasks = new TasksUiHandler(b.varde, SqlSchema.of(b.varde.schema()).wrap(b.dataSource),
            b.workflows != null, b.feeds != null);
        this.endpoints = Stream.of(b.workflows, b.feeds, tasks).filter(Objects::nonNull).toList();
        this.host = b.host;
        this.configuredIsLoopback = UiHttp.isLoopbackHost(b.host);
        this.allowedHosts = b.allowedHosts;
        this.hosts = new UiHosts(b.host, b.allowedHosts);
        this.requestTimeout = b.requestTimeout;
        this.configuredPort = b.port;
        this.users = b.users;
        this.inFlightRequests = new Semaphore(b.maxConcurrentRequests);
        this.indexHtml = UiHttp.loadResourceOrNull(STATIC_PREFIX + "/index.html");
    }

    public static Builder builder(Varde varde, DataSource dataSource) {
        return new Builder(varde, dataSource);
    }

    public synchronized void start() {
        if (server != null) {
            return;
        }
        if (users == null && !configuredIsLoopback) {
            throw new IllegalStateException(
                "Refusing to start VardeUiServer on non-loopback host '" + host + "' without users or an authorizer");
        }
        if (allowedHosts.isEmpty() && UiHosts.isWildcard(host)) {
            throw new IllegalStateException("Refusing to start VardeUiServer on every interface ('" + host
                + "') without allowedHosts: give the host names or addresses its users open it at"
                + " (varde.ui.allowed-hosts in Spring)");
        }
        try {
            HttpServer http = HttpServer.create(new InetSocketAddress(host, configuredPort), 0);
            ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
            ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1,
                Thread.ofPlatform().daemon().name("varde-ui-deadlines").factory());
            timer.setRemoveOnCancelPolicy(true);
            http.setExecutor(exec);
            http.createContext("/", ex -> handleRequest(ex, timer));
            this.boundPort = http.getAddress().getPort();
            http.start();
            this.server = http;
            this.executor = exec;
            this.deadlines = timer;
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
    public synchronized void close() {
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
        ScheduledExecutorService timer = this.deadlines;
        this.deadlines = null;
        if (timer != null) {
            timer.shutdownNow();
        }
    }

    private void handleRequest(HttpExchange ex, ScheduledExecutorService timer) throws IOException {
        Deadline deadline = new Deadline();
        Future<?> alarm = null;
        // Not try-with-resources: that would close the exchange before the catch blocks could send 400/500
        try {
            alarm = timer.schedule(deadline::expire, requestTimeout.toNanos(), TimeUnit.NANOSECONDS);
            dispatch(ex);
        } catch (IllegalArgumentException | DateTimeParseException e) {
            fail(ex, deadline, 400, "bad_request");
        } catch (InterruptedException e) {
            // Either the deadline, which fail() reports, or close()
            fail(ex, deadline, 503, "service_unavailable");
        } catch (RejectedExecutionException e) {
            fail(ex, deadline, 503, "service_unavailable");
        } catch (RuntimeException | IOException e) {
            // Never echo raw SQL or internal error details to HTTP callers
            log.warn("Varde UI request failed: {}", e.getMessage());
            fail(ex, deadline, 500, "internal_error");
        } finally {
            deadline.finish();
            if (alarm != null) {
                alarm.cancel(false);
            }
            ex.close();
        }
    }

    /** Answers with an error, unless an answer is already on its way. */
    private static void fail(HttpExchange ex, Deadline deadline, int status, String error) throws IOException {
        boolean timedOut = deadline.finish();
        if (ex.getResponseCode() == -1) {
            UiHttp.sendJson(ex, timedOut ? 503 : status, "{\"error\":\"" + (timedOut ? "timeout" : error) + "\"}");
        }
    }

    private void dispatch(HttpExchange ex) throws IOException, InterruptedException {
        // Validate Host & Origin headers on every request to block DNS rebinding & cross-site requests
        if (!hosts.allowsHost(ex.getRequestHeaders().getFirst("Host"), boundPort)
            || !hosts.allowsOrigin(ex.getRequestHeaders().getFirst("Origin"), boundPort)) {
            UiHttp.sendJson(ex, 403, "{\"error\":\"forbidden_origin\"}");
            return;
        }
        // Only an edited payload or a signal's comes as a body, and a short one: refuse one that would take long to
        // read or drain
        if (ex.getRequestHeaders().containsKey("Transfer-Encoding")) {
            UiHttp.sendJson(ex, 411, "{\"error\":\"length_required\"}");
            return;
        }
        String length = ex.getRequestHeaders().getFirst("Content-Length");
        if (length != null && Long.parseLong(length.strip()) > MAX_REQUEST_BODY_BYTES) {
            UiHttp.sendJson(ex, 413, "{\"error\":\"body_too_large\"}");
            return;
        }

        String method = ex.getRequestMethod();
        String path = Objects.requireNonNullElse(ex.getRequestURI().getRawPath(), "");

        if (!path.startsWith("/api/")) {
            if ("GET".equals(method) && serveStatic(ex, path)) {
                return;
            }
            UiHttp.sendJson(ex, 404, "{\"error\":\"not_found\"}");
            return;
        }

        boolean post = "POST".equals(method);
        if (post) {
            String csrf = ex.getRequestHeaders().getFirst(CSRF_HEADER);
            if (csrf == null || csrf.isBlank()) {
                UiHttp.sendJson(ex, 403, "{\"error\":\"missing_csrf_header\"}");
                return;
            }
        }
        UiUser user = users == null ? ANYONE : users.apply(ex);
        if (user == null || (post && !user.mayChange())) {
            UiHttp.sendJson(ex, 403, "{\"error\":\"forbidden\"}");
            return;
        }
        // Bound concurrent API requests so dashboard refreshes can never starve the DB pool
        if (!inFlightRequests.tryAcquire(2, TimeUnit.SECONDS)) {
            UiHttp.sendJson(ex, 503, "{\"error\":\"too_many_requests\"}");
            return;
        }
        try {
            String body = post ? readBody(ex) : null;
            UiAnswer answer = answer(method, UiCall.of(user, path, ex.getRequestURI().getRawQuery(), body));
            UiHttp.sendJson(ex, answer.status(), answer.json());
        } finally {
            inFlightRequests.release();
        }
    }

    /** The body of a {@code POST}, which the checks above have bounded, or null if it has none. */
    private static @Nullable String readBody(HttpExchange ex) throws IOException {
        byte[] bytes = ex.getRequestBody().readNBytes(MAX_REQUEST_BODY_BYTES + 1);
        if (bytes.length > MAX_REQUEST_BODY_BYTES) {
            throw new IllegalArgumentException("The body is too large");
        }
        return bytes.length == 0 ? null : new String(bytes, StandardCharsets.UTF_8);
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

    private boolean serveStatic(HttpExchange ex, String path) throws IOException {
        if (indexHtml == null) {
            return false;
        }
        if ("/".equals(path) || "/index.html".equals(path)) {
            UiHttp.sendBytes(ex, 200, "text/html; charset=utf-8", indexHtml, "no-cache");
            return true;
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

    public static final class Builder {
        private final Varde varde;
        private final DataSource dataSource;
        private @Nullable UiEndpoint workflows;
        private @Nullable UiEndpoint feeds;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable Function<HttpExchange, @Nullable UiUser> users;
        private int maxConcurrentRequests = 8;
        private List<String> allowedHosts = List.of();
        private Duration requestTimeout = Duration.ofSeconds(30);

        private Builder(Varde varde, DataSource dataSource) {
            this.varde = Objects.requireNonNull(varde, "varde");
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        public Builder host(String host) {
            this.host = Objects.requireNonNull(host, "host");
            return this;
        }

        /**
         * Further hosts that the dashboard is opened at, as the browser shows them: {@code varde.example.com},
         * {@code 10.0.0.5:8085}, {@code [2001:db8::1]}. One without a port is allowed with any. A request
         * whose {@code Host} or {@code Origin} is neither one of these nor the {@linkplain #host host} and
         * port it is bound to is refused, which keeps other sites out.
         *
         * <p>Needed behind a proxy that passes on the name its users give, and when {@code host} is
         * {@code 0.0.0.0} or {@code ::}, which says nothing about the names the server has.
         */
        public Builder allowedHosts(Collection<String> allowedHosts) {
            List<String> copy = List.copyOf(allowedHosts);
            copy.forEach(UiHosts::check);
            this.allowedHosts = copy;
            return this;
        }

        /** The same as {@link #allowedHosts(Collection)}. */
        public Builder allowedHosts(String... allowedHosts) {
            return allowedHosts(List.of(allowedHosts));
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

        /**
         * Finds out who a request to the API is from, and so what they may do; null refuses it. Without this or an
         * {@link #authorizer} the dashboard only runs on loopback, where anyone may look and nobody change anything.
         *
         * <p>It may look at the headers that a proxy in front adds after it has signed people in. Make sure then that the
         * dashboard can only be reached through the proxy, as anyone else could set those headers too:
         * {@snippet :
         * .users(request -> {
         *     String name = request.getRequestHeaders().getFirst("X-Forwarded-User");
         *     return name == null ? null : admins.contains(name) ? UiUser.operator(name) : UiUser.viewer(name);
         * })
         * }
         */
        public Builder users(Function<HttpExchange, @Nullable UiUser> users) {
            this.users = Objects.requireNonNull(users, "users");
            return this;
        }

        /** Lets those who pass do everything, as a user called "dashboard". Replaces {@link #users}, which can tell them apart. */
        public Builder authorizer(Predicate<HttpExchange> authorizer) {
            Objects.requireNonNull(authorizer, "authorizer");
            return users(request -> authorizer.test(request) ? UiUser.operator("dashboard") : null);
        }

        /** Shows the runs of {@code workflows} and lets operators change them. Without this the dashboard has no workflows. */
        public Builder workflows(io.github.khopland.varde.workflow.VardeWorkflows workflows) {
            Objects.requireNonNull(workflows, "workflows");
            this.workflows = new FlowsUiHandler(workflows);
            return this;
        }

        /** Mounts {@code /api/feeds/*} live feed admin endpoints (seek, replay, peek, skip-failing, reset) backed by {@code feeds}. */
        public Builder feeds(io.github.khopland.varde.feed.VardeFeeds feeds) {
            Objects.requireNonNull(feeds, "feeds");
            this.feeds = new FeedsUiHandler(feeds);
            return this;
        }

        public VardeUiServer build() {
            return new VardeUiServer(this);
        }
    }
}
