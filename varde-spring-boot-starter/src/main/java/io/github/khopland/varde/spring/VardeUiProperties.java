package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Dashboard configuration under {@code varde.ui.*}. */
@ConfigurationProperties(prefix = "varde.ui")
public class VardeUiProperties {

    /**
     * Access mode for the dashboard.
     */
    public enum Mode {
        /** {@link #DEV} when Spring Boot DevTools is on the classpath, {@link #PROTECTED} otherwise. */
        AUTO,
        /** Local / test mode: permits anonymous operator access when no user is authenticated. */
        DEV,
        /** Production mode: fail-closed; requires authentication via a {@link VardeUiUserResolver} or Spring Security. */
        PROTECTED
    }

    /**
     * Whether to enable the dashboard. When unset ({@code null}), auto-enabled if Spring Boot DevTools is on the
     * classpath and disabled otherwise.
     */
    private @Nullable Boolean enabled;
    /** Access mode: {@code auto} (default), {@code dev}, or {@code protected}. */
    private Mode mode = Mode.AUTO;
    /** Mount path when embedded in Spring MVC (default {@code /varde}). */
    private String path = "/varde";
    /**
     * Roles (checked via {@code HttpServletRequest.isUserInRole}) that grant operator access when using the default
     * {@code Principal}-based resolver in {@link Mode#PROTECTED}. Authenticated users without a matching role get
     * read-only viewer access without payloads.
     */
    private List<String> operatorRoles = new ArrayList<>();
    /**
     * Run the standalone {@code VardeUiServer} on {@code host:port} instead of mounting inside Spring MVC.
     * Non-web applications always run standalone.
     */
    private boolean standalone = false;
    private String host = "127.0.0.1";
    private int port = 8085;
    /**
     * Further hosts the standalone dashboard is opened at, such as varde.example.com or 10.0.0.5:8085. Needed
     * behind a proxy, and to listen on every interface (0.0.0.0 or ::).
     */
    private List<String> allowedHosts = new ArrayList<>();
    /** How long one API request may run before it is cut off with {@code 503} (default 30 s). */
    private Duration requestTimeout = Duration.ofSeconds(30);
    /** API requests served at once; another waits up to 2 s for a slot, then gets {@code 503} (default 8). */
    private int maxConcurrentRequests = 8;
    /** Whether callers with payload access may export unredacted repro bundles ({@code ?redact=none}; default false). */
    private boolean allowUnredactedRepro = false;

    public @Nullable Boolean getEnabled() {
        return enabled;
    }

    public void setEnabled(@Nullable Boolean enabled) {
        this.enabled = enabled;
    }

    public Mode getMode() {
        return mode;
    }

    public void setMode(Mode mode) {
        this.mode = Objects.requireNonNull(mode, "varde.ui.mode must not be null");
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        if (path == null || path.isBlank()) {
            throw new IllegalArgumentException("varde.ui.path must not be blank");
        }
        this.path = path;
    }

    public List<String> getOperatorRoles() {
        return operatorRoles;
    }

    public void setOperatorRoles(@Nullable List<String> operatorRoles) {
        this.operatorRoles = operatorRoles != null ? new ArrayList<>(operatorRoles) : new ArrayList<>();
    }

    public boolean isStandalone() {
        return standalone;
    }

    public void setStandalone(boolean standalone) {
        this.standalone = standalone;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("varde.ui.port must be in [0, 65535]");
        }
        this.port = port;
    }

    public List<String> getAllowedHosts() {
        return allowedHosts;
    }

    public void setAllowedHosts(@Nullable List<String> allowedHosts) {
        this.allowedHosts = allowedHosts != null ? new ArrayList<>(allowedHosts) : new ArrayList<>();
    }

    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    public void setRequestTimeout(Duration requestTimeout) {
        if (!requestTimeout.isPositive()) {
            throw new IllegalArgumentException("varde.ui.request-timeout must be > 0");
        }
        this.requestTimeout = requestTimeout;
    }

    public int getMaxConcurrentRequests() {
        return maxConcurrentRequests;
    }

    public void setMaxConcurrentRequests(int maxConcurrentRequests) {
        if (maxConcurrentRequests < 1) {
            throw new IllegalArgumentException("varde.ui.max-concurrent-requests must be >= 1");
        }
        this.maxConcurrentRequests = maxConcurrentRequests;
    }

    public boolean isAllowUnredactedRepro() {
        return allowUnredactedRepro;
    }

    public void setAllowUnredactedRepro(boolean allowUnredactedRepro) {
        this.allowUnredactedRepro = allowUnredactedRepro;
    }
}
