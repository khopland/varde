package io.github.khopland.varde.ui;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.sql.DataSource;

import io.github.khopland.varde.ReproRedactor;
import io.github.khopland.varde.Varde;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lightweight, zero-dependency JDK 25 virtual-thread HTTP server hosting {@link VardeUi}.
 *
 * <p>For applications that already run an HTTP server (Spring MVC, Jakarta Servlet, Ktor, Javalin, and so on),
 * prefer embedding {@link VardeUi} directly so the application's own authentication and authorization stack covers it.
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
    /** Who asks when nobody has to say who they are, which is only so on loopback. */
    private static final UiUser ANYONE = new UiUser("anyone", false, true);
    static final Duration ADMIN_QUERY_TIMEOUT = Duration.ofSeconds(10);

    private final VardeUi ui;
    private final String host;
    private final boolean configuredIsLoopback;
    private final List<String> allowedHosts;
    private final UiHosts hosts;
    private final int configuredPort;
    private final @Nullable Function<HttpExchange, @Nullable UiUser> users;

    private volatile @Nullable HttpServer server;
    private volatile @Nullable ExecutorService executor;
    private volatile int boundPort;

    private VardeUiServer(Builder b) {
        this.ui = b.ui.build();
        this.host = b.host;
        this.configuredIsLoopback = UiHttp.isLoopbackHost(b.host);
        this.allowedHosts = b.allowedHosts;
        this.hosts = new UiHosts(b.host, b.allowedHosts);
        this.configuredPort = b.port;
        this.users = b.users;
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
        ui.close();
    }

    private void handleRequest(HttpExchange ex) throws IOException {
        try {
            dispatch(ex);
        } catch (IllegalArgumentException e) {
            if (ex.getResponseCode() == -1) {
                UiHttp.sendJson(ex, 400, "{\"error\":\"bad_request\"}");
            }
        } catch (RuntimeException | IOException e) {
            log.warn("Varde UI request failed: {}", e.getMessage());
            if (ex.getResponseCode() == -1) {
                UiHttp.sendJson(ex, 500, "{\"error\":\"internal_error\"}");
            }
        } finally {
            ex.close();
        }
    }

    private void dispatch(HttpExchange ex) throws IOException {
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
        if (length != null && Long.parseLong(length.strip()) > VardeUi.MAX_REQUEST_BODY_BYTES) {
            UiHttp.sendJson(ex, 413, "{\"error\":\"body_too_large\"}");
            return;
        }

        String method = ex.getRequestMethod();
        String path = Objects.requireNonNullElse(ex.getRequestURI().getRawPath(), "");
        String csrf = ex.getRequestHeaders().getFirst(VardeUi.CSRF_HEADER);
        boolean csrfPresent = csrf != null && !csrf.isBlank();

        UiResponse response = ui.handle(
            method,
            path,
            ex.getRequestURI().getRawQuery(),
            csrfPresent,
            () -> users == null ? ANYONE : users.apply(ex),
            () -> readBody(ex)
        );
        UiHttp.sendBytes(ex, response.status(), response.contentType(), response.body(), response.cacheControl());
    }

    /** The body of a {@code POST}, which the checks above have bounded, or null if it has none. */
    private static @Nullable String readBody(HttpExchange ex) throws IOException {
        byte[] bytes = ex.getRequestBody().readNBytes(VardeUi.MAX_REQUEST_BODY_BYTES + 1);
        if (bytes.length > VardeUi.MAX_REQUEST_BODY_BYTES) {
            throw new IllegalArgumentException("The body is too large");
        }
        return bytes.length == 0 ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    public static final class Builder {
        private final VardeUi.Builder ui;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable Function<HttpExchange, @Nullable UiUser> users;
        private List<String> allowedHosts = List.of();

        private Builder(Varde varde, DataSource dataSource) {
            this.ui = VardeUi.builder(varde, dataSource);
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
            ui.requestTimeout(requestTimeout);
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
            ui.maxConcurrentRequests(maxConcurrentRequests);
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
            ui.workflows(workflows);
            return this;
        }

        /** Mounts {@code /api/feeds/*} live feed admin endpoints (seek, replay, peek, skip-failing, reset) backed by {@code feeds}. */
        public Builder feeds(io.github.khopland.varde.feed.VardeFeeds feeds) {
            ui.feeds(feeds);
            return this;
        }

        /** Sets the PII/secret redactor used by {@code /repro} export endpoints (defaults to {@link ReproRedactor#defaults()}). */
        public Builder reproRedactor(ReproRedactor redactor) {
            ui.reproRedactor(redactor);
            return this;
        }

        /** Allows callers with {@link UiUser#seesPayloads()} to request {@code ?redact=none} on {@code /repro} exports. */
        public Builder allowUnredactedRepro(boolean allow) {
            ui.allowUnredactedRepro(allow);
            return this;
        }

        public VardeUiServer build() {
            return new VardeUiServer(this);
        }
    }
}
